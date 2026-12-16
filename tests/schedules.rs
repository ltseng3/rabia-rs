//! Deterministic delivery-order stress tests. No claim of liveness.
use rabia_rs::*;
#[derive(Clone)]
#[allow(clippy::large_enum_variant)] // Test events mirror the bounded Copy wire payload.
enum Event {
    Wire(Envelope),
    Coin(Phase, bool),
}
fn rng(s: &mut u64) -> u64 {
    *s = s
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *s
}
fn emit(
    id: usize,
    slot: Slot,
    n: usize,
    effects: Vec<Effect>,
    pending: &mut Vec<(usize, Event)>,
    decisions: &mut Vec<Value>,
    seed: u64,
) {
    for e in effects {
        match e {
            Effect::Broadcast(message) => {
                for dst in 0..n {
                    if dst != id {
                        let event = Event::Wire(Envelope {
                            slot,
                            sender: PeerId(id as u16),
                            message: message.clone(),
                        });
                        pending.push((dst, event.clone()));
                        // Duplicated deliveries must not affect a quorum.
                        if (seed.wrapping_add(dst as u64).wrapping_add(id as u64)).is_multiple_of(7)
                        {
                            pending.push((dst, event));
                        }
                    }
                }
            }
            Effect::RequestCoin(phase) => pending.push((
                id,
                Event::Coin(phase, (seed.wrapping_add(phase.0) & 1) == 1),
            )),
            Effect::Decide(value) => decisions.push(value),
        }
    }
}
#[test]
fn asynchronous_schedules_preserve_decision_agreement_and_majority_provenance() {
    let mut total = 0;
    for n in [3usize, 5] {
        for seed in 0..128u64 {
            let slot = Slot(seed);
            let config = Config::new(n as u16).unwrap();
            let proposals: Vec<_> = (0..n)
                .map(|i| Command::sample((i as u64 + seed) % (1 + seed % 3)))
                .collect();
            let mut random = seed + 1;
            let mut pending = Vec::new();
            let mut decisions = Vec::new();
            let mut nodes: Vec<_> = proposals
                .iter()
                .enumerate()
                .map(|(id, command)| {
                    let (node, step) =
                        Replica::new(config, PeerId(id as u16), slot, command.clone()).unwrap();
                    emit(
                        id,
                        slot,
                        n,
                        step.effects,
                        &mut pending,
                        &mut decisions,
                        seed,
                    );
                    node
                })
                .collect();
            // Some executions deliberately stop delivering messages to a node.
            // Already-emitted messages remain deliverable after a crash.
            let crashed = if seed.is_multiple_of(4) {
                Some(n - 1)
            } else {
                None
            };
            let mut stalled = 0;
            for _ in 0..5000 {
                if pending.is_empty() || stalled > pending.len() * 8 + 8 {
                    break;
                }
                let idx = (rng(&mut random) as usize) % pending.len();
                let (id, event) = pending.swap_remove(idx);
                if crashed == Some(id) {
                    continue;
                }
                let step = match event.clone() {
                    Event::Wire(m) => nodes[id].receive(m),
                    Event::Coin(p, b) => nodes[id].coin(p, b),
                }
                .unwrap_or_else(|e| panic!("n={n} seed={seed} id={id} {e}"));
                if step.status == Status::Deferred {
                    pending.push((id, event));
                    stalled += 1;
                } else {
                    stalled = 0;
                    emit(
                        id,
                        slot,
                        n,
                        step.effects,
                        &mut pending,
                        &mut decisions,
                        seed,
                    );
                }
                if nodes
                    .iter()
                    .filter(|r| crashed != Some(usize::from(r.id().0)))
                    .all(Replica::is_terminal)
                {
                    break;
                }
            }
            for d in &decisions {
                assert_eq!(d, &decisions[0], "n={n} seed={seed}");
                if let Value::Command(c) = d {
                    assert!(
                        proposals.iter().filter(|p| *p == c).count() >= config.quorum(),
                        "n={n} seed={seed}"
                    );
                }
            }
            assert!(decisions.len() <= n);
            total += decisions.len();
        }
    }
    assert!(
        total > 100,
        "nonvacuity: exercise many actual decisions, got {total}"
    );
}
