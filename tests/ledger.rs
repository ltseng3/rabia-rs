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
    assert_eq!(l.commit(1, v.clone()), Commit::WrongSlot);
    assert!(l.is_empty());
    assert_eq!(
        l.commit(0, v.clone()),
        Commit::Applied(Some((r.id, Response::Value(None))))
    );
    assert_eq!(l.commit(0, v.clone()), Commit::WrongSlot);
    assert_eq!(l.commit(1, Value::Empty), Commit::Applied(None));
    assert_eq!(
        l.commit(2, v.clone()),
        Commit::Applied(Some((r.id, Response::Value(None))))
    );
    assert_eq!(l.get(3), Some(10));
    assert_eq!(l.entries(), &[v.clone(), Value::Empty, v]);
}

#[test]
fn singleton_ledger_refuses_batch_instead_of_dropping_tail() {
    let mut ledger = Ledger::new();
    let request = Request {
        id: RequestId {
            client: 1,
            sequence: 1,
        },
        operation: Operation::Put { key: 1, value: 5 },
    };
    let batch = rabia_rs::batch::build(&[request, request], PeerId(0), 0).unwrap();
    assert_eq!(
        ledger.commit(0, Value::Command(batch)),
        Commit::InvalidCommand
    );
    assert!(ledger.is_empty());
    assert_eq!(ledger.get(1), None);
}
