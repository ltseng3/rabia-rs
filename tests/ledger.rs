use rabia_rs::ledger::{Commit, Ledger};
use rabia_rs::request::{Operation, Request, RequestId, Response};
use rabia_rs::{PeerId, Value};

#[test]
fn ordered_commit_and_empty_or_duplicate_slots() {
    let mut l = Ledger::new();
    let r = Request {
        id: RequestId {
            client: 8,
            sequence: 1,
        },
        operation: Operation::Put { key: 3, value: 10 },
    };
    let v = Value::Command(r.command(PeerId(0), 0));
    assert_eq!(l.commit(1, v), Commit::WrongSlot);
    assert!(l.is_empty());
    assert_eq!(
        l.commit(0, v),
        Commit::Applied(Some((r.id, Response::Value(None))))
    );
    assert_eq!(l.commit(0, v), Commit::WrongSlot);
    assert_eq!(l.commit(1, Value::Empty), Commit::Applied(None));
    assert_eq!(
        l.commit(2, v),
        Commit::Applied(Some((r.id, Response::Value(None))))
    );
    assert_eq!(l.get(3), Some(10));
    assert_eq!(l.entries(), &[v, Value::Empty, v]);
}

#[test]
        id: RequestId {
            client: 1,
            sequence: 1,
        },
    assert_eq!(
        ledger.commit(0, Value::Command(batch)),
        Commit::InvalidCommand
    );
