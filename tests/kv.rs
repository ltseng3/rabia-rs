use rabia_rs::kv::{Machine, Operation, Request, RequestId, Response};
#[test]
fn verified_machine_retries_and_conflicting_ids_are_noops() {
    let mut m = Machine::new();
    let put = Request {
        id: RequestId {
            client: 1,
            sequence: 1,
        },
        operation: Operation::Put { key: 7, value: 42 },
    };
    assert_eq!(m.execute(put), Response::Value(None));
    let overwrite = Request {
        id: RequestId {
            client: 1,
            sequence: 2,
        },
        operation: Operation::Put { key: 7, value: 43 },
    };
    assert_eq!(m.execute(overwrite), Response::Value(Some(42)));
    assert_eq!(m.execute(put), Response::Value(None));
    assert_eq!(
        m.execute(Request {
            operation: Operation::Delete { key: 7 },
            ..put
        }),
        Response::IdConflict
    );
    assert_eq!(m.get(7), Some(43));
    let get = Request {
        id: RequestId {
            client: 1,
            sequence: 3,
        },
        operation: Operation::Get { key: 7 },
    };
    assert_eq!(m.execute(get), Response::Value(Some(43)));
    assert_eq!(
        m.execute(Request {
            id: RequestId {
                client: 1,
                sequence: 4
            },
            operation: Operation::Delete { key: 7 }
        }),
        Response::Value(Some(43))
    );
    assert_eq!(m.execute(get), Response::Value(Some(43)));
    assert_eq!(m.get(7), None);
}
