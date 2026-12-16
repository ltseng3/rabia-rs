use rabia_rs::*;

const SLOT: Slot = Slot(7);
fn msg(sender: u16, message: Message) -> Envelope {
    Envelope {
        slot: SLOT,
        sender: PeerId(sender),
        message,
    }
}
fn node(id: u16, command: u64) -> Replica {
    Replica::new(
        Config::new(3).unwrap(),
        PeerId(id),
        SLOT,
        Command::sample(command),
    )
    .unwrap()
    .0
}
fn state(p: u64, v: Value) -> Message {
    Message::State {
        phase: Phase(p),
        value: v,
    }
}
fn vote(p: u64, v: Vote) -> Message {
    Message::Vote {
        phase: Phase(p),
        vote: v,
    }
}

#[test]
fn single_replica_decides_actual_zero_command() {
    let (r, s) =
        Replica::new(Config::new(1).unwrap(), PeerId(0), SLOT, Command::sample(0)).unwrap();
    assert_eq!(r.decision(), Some(Value::Command(Command::sample(0))));
    assert_eq!(
        s.effects
            .iter()
            .filter(|e| matches!(e, Effect::Decide(_)))
            .count(),
        1
    );
}

#[test]
fn duplicate_sender_does_not_fill_quorum_and_bad_context_is_ignored() {
    let (mut r, _) =
        Replica::new(Config::new(5).unwrap(), PeerId(0), SLOT, Command::sample(1)).unwrap();
    let m = msg(1, Message::Proposal(Command::sample(1)));
    assert!(r.receive(m.clone()).unwrap().effects.is_empty());
    assert_eq!(r.receive(m.clone()).unwrap().status, Status::Duplicate);
    assert_eq!(
        r.receive(msg(0, Message::Proposal(Command::sample(2))))
            .unwrap()
            .status,
        Status::SelfMessage
    );
    assert_eq!(
        r.receive(msg(5, Message::Proposal(Command::sample(1))))
            .unwrap()
            .status,
        Status::InvalidSender
    );
    assert_eq!(
        r.receive(Envelope { slot: Slot(8), ..m }).unwrap().status,
        Status::WrongSlot
    );
    assert_eq!(
        r.receive(msg(2, Message::Proposal(Command::sample(1))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(
            0,
            Value::Command(Command::sample(1))
        ))]
    );
}

#[test]
fn conflicting_duplicate_fails_closed() {
    let (mut r, _) =
        Replica::new(Config::new(5).unwrap(), PeerId(0), SLOT, Command::sample(1)).unwrap();
    assert_eq!(
        r.receive(msg(1, Message::Proposal(Command::sample(1))))
            .unwrap()
            .status,
        Status::Accepted
    );
    assert_eq!(
        r.receive(msg(1, Message::Proposal(Command::sample(2)))),
        Err(Error::ConflictingDuplicate { sender: PeerId(1) })
    );
    assert!(r.is_terminal());
    assert_eq!(r.decision(), None);
}

#[test]
fn early_messages_are_deferred_and_retried() {
    let mut r = node(0, 42);
    let early = msg(1, vote(0, Vote::Known(Value::Command(Command::sample(42)))));
    assert_eq!(r.receive(early.clone()).unwrap().status, Status::Deferred);
    assert_eq!(
        r.receive(msg(1, state(2, Value::Empty))).unwrap().status,
        Status::Deferred
    );
    assert_eq!(
        r.receive(msg(1, Message::Proposal(Command::sample(42))))
            .unwrap()
            .status,
        Status::Accepted
    );
    assert_eq!(r.receive(early.clone()).unwrap().status, Status::Deferred);
    assert_eq!(
        r.receive(msg(1, state(0, Value::Command(Command::sample(42)))))
            .unwrap()
            .status,
        Status::Accepted
    );
    assert_eq!(
        r.receive(early.clone()).unwrap().effects,
        vec![Effect::Decide(Value::Command(Command::sample(42)))]
    );
    assert_eq!(r.receive(early.clone()).unwrap().status, Status::Terminal);
}

#[test]
fn errata_trace_survivors_recover_candidate_from_state_without_proposal_majority() {
    let mut r0 = node(0, 42);
    let mut r1 = node(1, 42);
    let mut r2 = node(2, 43);
    let x = Value::Command(Command::sample(42));
    assert_eq!(
        r0.receive(msg(1, Message::Proposal(Command::sample(42))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(0, x.clone()))]
    );
    assert_eq!(
        r1.receive(msg(2, Message::Proposal(Command::sample(43))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(0, Value::Empty))]
    );
    assert_eq!(
        r2.receive(msg(1, Message::Proposal(Command::sample(42))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(0, Value::Empty))]
    );
    // R0 crashes after broadcasting state X. Neither survivor saw X majority.
    for r in [&mut r1, &mut r2] {
        assert_eq!(
            r.receive(msg(0, state(0, x.clone()))).unwrap().effects,
            vec![Effect::Broadcast(vote(0, Vote::Unknown))]
        );
    }
    assert_eq!(
        r1.receive(msg(2, vote(0, Vote::Unknown))).unwrap().effects,
        vec![Effect::RequestCoin(Phase(0))]
    );
    assert_eq!(
        r2.receive(msg(1, vote(0, Vote::Unknown))).unwrap().effects,
        vec![Effect::RequestCoin(Phase(0))]
    );
    for r in [&mut r1, &mut r2] {
        assert_eq!(
            r.coin(Phase(0), true).unwrap().effects,
            vec![Effect::Broadcast(state(1, x.clone()))]
        );
        assert_eq!(r.coin(Phase(0), true).unwrap().status, Status::Stale);
    }
    assert_eq!(
        r1.receive(msg(2, state(1, x.clone()))).unwrap().effects,
        vec![Effect::Broadcast(vote(1, Vote::Known(x.clone())))]
    );
    assert_eq!(
        r2.receive(msg(1, state(1, x.clone()))).unwrap().effects,
        vec![Effect::Broadcast(vote(1, Vote::Known(x.clone())))]
    );
    assert_eq!(
        r1.receive(msg(2, vote(1, Vote::Known(x.clone()))))
            .unwrap()
            .effects,
        vec![Effect::Decide(x.clone())]
    );
    assert_eq!(
        r2.receive(msg(1, vote(1, Vote::Known(x.clone()))))
            .unwrap()
            .effects,
        vec![Effect::Decide(x.clone())]
    );
}

#[test]
fn mixed_votes_forward_known_candidate_even_if_local_state_was_empty() {
    let mut r = node(0, 43);
    let x = Value::Command(Command::sample(42));
    assert_eq!(
        r.receive(msg(1, Message::Proposal(Command::sample(42))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(0, Value::Empty))]
    );
    assert_eq!(
        r.receive(msg(1, state(0, x.clone()))).unwrap().effects,
        vec![Effect::Broadcast(vote(0, Vote::Unknown))]
    );
    assert_eq!(
        r.receive(msg(1, vote(0, Vote::Known(x.clone()))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(1, x.clone()))]
    );
}

#[test]
fn membership_and_conflicting_candidate_checks() {
    assert_eq!(Config::new(0), Err(Error::InvalidMembership));
    assert_eq!(Config::new(4), Err(Error::InvalidMembership));
    assert!(Replica::new(Config::new(3).unwrap(), PeerId(3), SLOT, Command::sample(0)).is_err());
    let mut r = node(0, 1);
    assert_eq!(
        r.receive(msg(1, Message::Proposal(Command::sample(1))))
            .unwrap()
            .status,
        Status::Accepted
    );
    assert_eq!(
        r.receive(msg(1, state(0, Value::Command(Command::sample(2))))),
        Err(Error::ConflictingCandidates)
    );
    assert!(r.is_terminal());
}

#[test]
fn fast_forfeit_returns_empty_not_command_zero() {
    let mut r = node(0, 0);
    assert_eq!(
        r.receive(msg(1, Message::Proposal(Command::sample(1))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(0, Value::Empty))]
    );
    assert_eq!(
        r.receive(msg(1, state(0, Value::Empty))).unwrap().effects,
        vec![Effect::Broadcast(vote(0, Vote::Known(Value::Empty)))]
    );
    assert_eq!(
        r.receive(msg(1, vote(0, Vote::Known(Value::Empty))))
            .unwrap()
            .effects,
        vec![Effect::Decide(Value::Empty)]
    );
    assert_eq!(r.decision(), Some(Value::Empty));
}

#[test]
fn all_unknown_coin_zero_advances_with_empty() {
    let mut r = node(1, 42);
    let x = Value::Command(Command::sample(42));
    assert_eq!(
        r.receive(msg(2, Message::Proposal(Command::sample(43))))
            .unwrap()
            .effects,
        vec![Effect::Broadcast(state(0, Value::Empty))]
    );
    assert_eq!(
        r.receive(msg(0, state(0, x.clone()))).unwrap().effects,
        vec![Effect::Broadcast(vote(0, Vote::Unknown))]
    );
    assert_eq!(
        r.receive(msg(2, vote(0, Vote::Unknown))).unwrap().effects,
        vec![Effect::RequestCoin(Phase(0))]
    );
    assert_eq!(
        r.coin(Phase(0), false).unwrap().effects,
        vec![Effect::Broadcast(state(1, Value::Empty))]
    );
    assert_eq!(r.coin(Phase(0), true).unwrap().status, Status::Stale);
}
