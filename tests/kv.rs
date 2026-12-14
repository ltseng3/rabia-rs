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

#[test]
fn indexed_history_accepts_sparse_and_extreme_ids_in_any_order() {
    let mut m = Machine::new();
    let mut expected = std::collections::HashMap::new();
    for i in 0..4096u64 {
        let id = RequestId {
            client: u64::MAX - i % 17,
            sequence: u64::MAX - i * 104729,
        };
        let r = Request {
            id,
            operation: Operation::Put { key: 0, value: i },
        };
        let previous = if i == 0 { None } else { Some(i - 1) };
        assert_eq!(m.execute(r), Response::Value(previous));
        expected.insert(id, (r, Response::Value(previous)));
    }
    for (id, (r, answer)) in expected {
        assert_eq!(m.completed(r), Some(answer));
        assert_eq!(m.execute(r), answer);
        assert_eq!(
            m.execute(Request {
                id,
                operation: Operation::Delete { key: 0 }
            }),
            Response::IdConflict
        );
    }
    assert_eq!(m.completed_count(), 4096);
    assert_eq!(m.get(0), Some(4095));
}

#[test]
#[ignore = "run in release mode to exercise multi-million-request index growth"]
fn request_index_across_observed_growth_points() {
    use std::time::{Duration, Instant};

    const GROUP: u64 = 64;
    const CLIENTS: u64 = 384;
    let request = |i| Request {
        id: RequestId {
            client: i % CLIENTS,
            sequence: i / CLIENTS,
        },
        operation: Operation::Put { key: 7, value: i },
    };
    let mut machine = Machine::new();
    let mut previous = None;
    let mut next = 0;
    // Each interval includes the first group after the corresponding former
    // hash-table growth point. Timings are diagnostic and have no pass cutoff.
    for end in [1_835_008 + GROUP, 3_670_016 + GROUP, 4_000_000] {
        let mut slowest = Duration::ZERO;
        let mut slowest_at = next;
        let started = Instant::now();
        while next < end {
            let start = Instant::now();
            for i in next..next + GROUP {
                assert_eq!(machine.execute(request(i)), Response::Value(previous));
                previous = Some(i);
            }
            let elapsed = start.elapsed();
            if elapsed > slowest {
                slowest = elapsed;
                slowest_at = next;
            }
            next += GROUP;
        }
        eprintln!(
            "index entries={end} elapsed={:?} slowest_group={slowest:?} preceding_entries={slowest_at}",
            started.elapsed()
        );
    }
    for i in [0, 1_835_008, 3_670_016, next - 1] {
        let put = request(i);
        let expected = Response::Value(i.checked_sub(1));
        assert_eq!(machine.completed(put), Some(expected));
        assert_eq!(machine.execute(put), expected);
        assert_eq!(
            machine.execute(Request {
                operation: Operation::Delete { key: 7 },
                ..put
            }),
            Response::IdConflict
        );
    }
    assert_eq!(machine.completed_count(), next as usize);
    assert_eq!(machine.get(7), Some(next - 1));
}
