use rabia_rs::request::{Operation, Request, RequestId, Response};
use rabia_rs::smr::{Effect, Engine, Event, Limits, PeerMessage};
use rabia_rs::wire::{COMMAND_LEN, MAX_FRAME, decode, encode};
use rabia_rs::{Config, MAX_BATCH, Message, PeerId, Phase, Slot, Value, Vote};
use std::collections::VecDeque;

fn request(seq: u64, op: Operation) -> Request {
    Request {
        id: RequestId {
            client: 1,
            sequence: seq,
        },
        operation: op,
    }
}
struct Cluster {
    nodes: Vec<Engine>,
    queue: VecDeque<(usize, Event)>,
    replies: Vec<(usize, RequestId, Response)>,
    dead: Option<usize>,
}
impl Cluster {
    fn new() -> Self {
        Self {
            nodes: (0..3)
                .map(|i| {
                    Engine::new(Config::new(3).unwrap(), PeerId(i), 42, Limits::default()).unwrap()
                })
                .collect(),
            queue: VecDeque::new(),
            replies: Vec::new(),
            dead: None,
        }
    }
    fn event(&mut self, i: usize, e: Event) {
        self.queue.push_back((i, e));
    }
    fn run(&mut self) {
        for _ in 0..100_000 {
            let Some((i, e)) = self.queue.pop_front() else {
                return;
            };
            if self.dead == Some(i) {
                continue;
            }
            for effect in self.nodes[i].step(e).unwrap() {
                match effect {
                    Effect::Broadcast(m) => {
                        for j in 0..self.nodes.len() {
                            if j != i {
                                self.event(
                                    j,
                                    Event::Peer(
                                        PeerId(i as u16),
                                        decode(&encode(m.clone())).unwrap(),
                                    ),
                                );
                            }
                        }
                    }
                    Effect::Send(j, m) => self.event(
                        j.0 as usize,
                        Event::Peer(PeerId(i as u16), decode(&encode(m.clone())).unwrap()),
                    ),
                    Effect::Reply(id, r) => self.replies.push((i, id, r)),
                }
            }
        }
        panic!("event bound exceeded");
    }
    fn assert_prefix(&self) {
        for a in &self.nodes {
            for b in &self.nodes {
                let k = a.log().len().min(b.log().len());
                assert_eq!(&a.log()[..k], &b.log()[..k]);
            }
        }
    }
}
#[test]
fn cross_replica_kv_and_duplicate_retry_after_crash() {
    let mut c = Cluster::new();
    let put = request(1, Operation::Put { key: 7, value: 100 });
    c.event(0, Event::Client(put));
    c.run();
    assert!(c.replies.contains(&(0, put.id, Response::Value(None))));
    c.assert_prefix();
    c.dead = Some(0);
    let get = request(2, Operation::Get { key: 7 });
    c.event(1, Event::Client(get));
    c.run();
    assert!(c.replies.contains(&(1, get.id, Response::Value(Some(100)))));
    let del = request(3, Operation::Delete { key: 7 });
    c.event(2, Event::Client(del));
    c.run();
    assert!(c.replies.contains(&(2, del.id, Response::Value(Some(100)))));
    c.event(1, Event::Client(put));
    c.run();
    assert!(c.replies.contains(&(1, put.id, Response::Value(None))));
    assert_eq!(c.nodes[1].local_value(7), None);
    assert_eq!(c.nodes[2].local_value(7), None);
    c.assert_prefix();
}
#[test]
fn conflicting_retry_does_not_execute() {
    let mut c = Cluster::new();
    let put = request(1, Operation::Put { key: 7, value: 1 });
    c.event(0, Event::Client(put));
    c.run();
    c.event(
        1,
        Event::Client(request(1, Operation::Put { key: 7, value: 2 })),
    );
    c.run();
    assert!(c.replies.contains(&(1, put.id, Response::IdConflict)));
    assert!(c.nodes.iter().all(|n| n.local_value(7) == Some(1)));
}
#[test]
fn codec_round_trips_and_rejects_noncanonical_frames() {
    let c = request(
        1,
        Operation::Put {
            key: u32::MAX,
            value: u64::MAX,
        },
    )
    .command(PeerId(2), u64::MAX);
    let v = Value::Command(c.clone());
    let slot = Slot(u64::MAX);
    let phase = Phase(u64::MAX);
    let messages = [
        PeerMessage::Request(c.clone()),
        PeerMessage::Consensus {
            slot,
            message: Message::Proposal(c.clone()),
        },
        PeerMessage::Consensus {
            slot,
            message: Message::State {
                phase,
                value: v.clone(),
            },
        },
        PeerMessage::Consensus {
            slot,
            message: Message::Vote {
                phase,
                vote: Vote::Unknown,
            },
        },
        PeerMessage::Consensus {
            slot,
            message: Message::Vote {
                phase,
                vote: Vote::Known(v.clone()),
            },
        },
        PeerMessage::Consensus {
            slot,
            message: Message::Vote {
                phase,
                vote: Vote::Known(Value::Empty),
            },
        },
        PeerMessage::Decision {
            slot,
            value: v.clone(),
        },
        PeerMessage::Decision {
            slot,
            value: Value::Empty,
        },
        PeerMessage::CatchUp { from: slot },
    ];
    for m in messages {
        let mut bytes = encode(m.clone());
        assert!(bytes.len() <= MAX_FRAME);
        assert_eq!(decode(&bytes), Ok(m));
        for i in 0..bytes.len() {
            assert!(decode(&bytes[..i]).is_err());
        }
        bytes.push(0);
        assert!(decode(&bytes).is_err());
    }
    assert!(decode(&[255]).is_err());
    assert!(decode(&[0; MAX_FRAME + 1]).is_err());
}

#[test]
fn delayed_replica_catches_up_without_restarting() {
    let mut c = Cluster::new();
    // Drop traffic to R2, but keep the existing process/state.
    c.dead = Some(2);
    let put = request(1, Operation::Put { key: 5, value: 10 });
    c.event(0, Event::Client(put));
    c.run();
    let del = request(2, Operation::Delete { key: 5 });
    c.event(1, Event::Client(del));
    c.run();
    assert!(c.nodes[2].log().is_empty());
    assert_eq!(c.nodes[0].log().len(), 2);
    c.dead = None;
    c.event(2, Event::Tick);
    c.run();
    c.assert_prefix();
    assert_eq!(c.nodes[2].log(), c.nodes[0].log());
    let get = request(3, Operation::Get { key: 5 });
    c.event(2, Event::Client(get));
    c.run();
    assert!(c.replies.contains(&(2, get.id, Response::Value(None))));
    c.assert_prefix();
}

#[test]
fn recover_multiple_pages_with_a_lost_head_and_duplicate_tail() {
    let mut c = Cluster::new();
    c.dead = Some(2);
    for value in 1..=513 {
        let put = request(value, Operation::Put { key: 5, value });
        c.event(0, Event::Client(put));
        c.run();
    }
    c.assert_prefix();
    assert_eq!(c.nodes[0].log().len(), 513);
    assert!(c.nodes[2].log().is_empty());

    // Drive the real request and reply paths without any new client traffic.
    // Lose slot zero on the first page, then deliver each page back to front.
    for (round, reached) in [0, 256, 512, 513].into_iter().enumerate() {
        let peer = PeerId((round % 2) as u16);
        let from = c.nodes[2].next_slot();
        let request = PeerMessage::CatchUp { from };
        let tick = c.nodes[2].step(Event::Tick).unwrap();
        assert_eq!(tick, [Effect::Send(peer, request.clone())]);
        let event = Event::Peer(PeerId(2), decode(&encode(request)).unwrap());
        let page = c.nodes[peer.0 as usize].step(event).unwrap();
        assert_eq!(page.len(), if round == 3 { 1 } else { 256 });
        for (offset, effect) in page.into_iter().enumerate().rev() {
            let Effect::Send(PeerId(2), message) = effect else {
                panic!("unexpected catch-up effect");
            };
            let slot = Slot(from.0 + offset as u64);
            let value = c.nodes[0].log()[slot.0 as usize].clone();
            assert_eq!(message, PeerMessage::Decision { slot, value });
            if round == 0 && offset == 0 {
                continue;
            }
            let event = Event::Peer(peer, decode(&encode(message)).unwrap());
            c.nodes[2].step(event.clone()).unwrap();
            assert!(c.nodes[2].step(event).unwrap().is_empty());
        }
        c.assert_prefix();
        let replica = &c.nodes[2];
        assert_eq!(replica.next_slot(), Slot(reached));
        assert_eq!(replica.stats().learned, reached);
        let buffered = if round == 0 { 255 } else { 0 };
        assert_eq!(replica.stats().future_buffered, buffered);
        assert_eq!(replica.local_value(5), (reached > 0).then_some(reached));
    }
    assert_eq!(c.nodes[2].stats().catchup_requests, 4);
    let first = request(1, Operation::Put { key: 5, value: 1 });
    assert_eq!(c.nodes[2].completed(first), Some(Response::Value(None)));
}

#[test]
fn conflicting_learned_value_stops_the_engine_before_any_further_output() {
    use rabia_rs::smr::Error;
    for slot in [Slot(0), Slot(999_999)] {
        let mut c = Cluster::new();
        let replica = &mut c.nodes[2];
        let put = request(1, Operation::Put { key: 5, value: 1 });
        let value = Value::Command(put.command(PeerId(0), 0));
        let learn = |value| Event::Peer(PeerId(0), PeerMessage::Decision { slot, value });
        replica.step(learn(value.clone())).unwrap();
        assert!(replica.step(learn(value.clone())).unwrap().is_empty());
        let before = replica.log().to_vec();
        let conflict = replica.step(learn(Value::Empty));
        assert_eq!(conflict, Err(Error::ConflictingDecision));
        assert!(replica.failed());
        assert_eq!(replica.step(Event::Tick), Err(Error::Failed));
        assert_eq!(replica.log(), before);
    }
}

#[test]
fn batch_is_one_slot_and_replay_is_per_request() {
    let mut c = Cluster::new();
    for node in &mut c.nodes {
        node.set_batch_size(32).unwrap();
    }
    let put = request(1, Operation::Put { key: 7, value: 10 });
    let get = request(2, Operation::Get { key: 7 });
    let del = request(3, Operation::Delete { key: 7 });
    c.event(0, Event::ClientBatch(vec![put, get, del, put]));
    c.run();
    c.assert_prefix();
    for node in &c.nodes {
        assert_eq!(node.log().len(), 1);
        assert_eq!(node.local_value(7), None);
        assert_eq!(node.stats().nonempty, 1);
        assert_eq!(node.stats().batch_entries, 4);
        assert_eq!(node.stats().new_requests, 3);
    }
    assert!(c.replies.contains(&(0, get.id, Response::Value(Some(10)))));
    c.event(1, Event::ClientBatch(vec![put, get, del]));
    c.run();
    assert!(c.nodes.iter().all(|n| n.log().len() == 1));
    assert!(c.replies.contains(&(1, get.id, Response::Value(Some(10)))));
}

#[test]
fn full_batch_is_one_slot_and_catches_up_with_last_write_intact() {
    let mut cluster = Cluster::new();
    for node in &mut cluster.nodes {
        assert!(node.set_batch_size(MAX_BATCH + 1).is_err());
        node.set_batch_size(MAX_BATCH).unwrap();
    }
    cluster.dead = Some(2);
    let last = MAX_BATCH as u64;
    let requests = (1..=last)
        .map(|value| request(value, Operation::Put { key: 7, value }))
        .collect();
    cluster.event(0, Event::ClientBatch(requests));
    cluster.run();
    assert!(cluster.nodes[2].log().is_empty());
    cluster.dead = None;
    cluster.event(2, Event::Tick);
    cluster.run();
    cluster.assert_prefix();
    for node in &cluster.nodes {
        assert_eq!(node.log().len(), 1);
        assert_eq!(node.stats().new_requests, last);
        assert_eq!(node.local_value(7), Some(last));
    }
    let expected: Vec<_> = (0..last)
        .map(|i| (i + 1, Response::Value((i > 0).then_some(i))))
        .collect();
    for replica in 0..cluster.nodes.len() {
        let replies: Vec<_> = cluster
            .replies
            .iter()
            .filter(|(node, _, _)| *node == replica)
            .map(|(_, id, response)| (id.sequence, *response))
            .collect();
        assert_eq!(replies, expected);
    }
    assert_eq!(cluster.nodes[2].stats().learned, 1);
}

#[test]
fn full_batch_codec_rejects_truncation_and_preserves_tail() {
    let mut reqs: Vec<_> = (0..MAX_BATCH as u64)
        .map(|i| {
            request(
                i,
                Operation::Put {
                    key: i as u32,
                    value: i,
                },
            )
        })
        .collect();
    for count in [65, MAX_BATCH - 1] {
        let requests = &reqs[..count];
        let partial = rabia_rs::batch::build(requests, PeerId(1), 0).unwrap();
        let msg = PeerMessage::Request(partial.clone());
        assert_eq!(decode(&encode(msg.clone())), Ok(msg));
        assert_eq!(
            rabia_rs::batch::requests(partial).as_deref(),
            Some(requests)
        );
    }
    let c = rabia_rs::batch::build(&reqs, PeerId(1), 0).unwrap();
    assert_eq!(rabia_rs::batch::requests(c.clone()), Some(reqs.clone()));
    reqs.push(reqs[0]);
    assert!(rabia_rs::batch::build(&reqs, PeerId(1), 0).is_none());

    let msg = PeerMessage::Consensus {
        slot: Slot(1),
        message: Message::Vote {
            phase: Phase(2),
            vote: Vote::Known(Value::Command(c)),
        },
    };
    let mut bytes = encode(msg.clone());
    assert!(bytes.len() <= MAX_FRAME);
    assert_eq!(decode(&bytes), Ok(msg));
    assert!(decode(&bytes[..bytes.len() - 1]).is_err());
    // Type tag, slot, phase, known-vote tag, command tag, command head.
    let count_index = 1 + 8 + 8 + 1 + 1 + COMMAND_LEN;
    assert_eq!(bytes[count_index] as usize, MAX_BATCH);
    for count in [0, MAX_BATCH as u8 + 1] {
        bytes[count_index] = count;
        assert_eq!(decode(&bytes), Err(rabia_rs::wire::DecodeError::Invalid));
    }
}
