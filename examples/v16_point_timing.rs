//! Single-owner point kernel diagnostic, not a serving/CPU benchmark.
use rabia_rs::payload::SharedPayload;
use rabia_rs::v16_application::{Application, Limits, Operation, Span};
use std::{hint::black_box, time::Instant};

const KEYS: u32 = 64;
const ENTRY_BYTES: usize = 64 + 4096 + 24;

#[derive(Clone, Copy)]
enum Kind {
    RangeHit,
    RangeMiss,
    PutPrevious,
    DeletePrevious,
}

fn populate(app: &mut Application, value: &SharedPayload) {
    for i in 0..KEYS {
        drop(
            app.apply(Operation::Put {
                key: &i.to_be_bytes(),
                value,
                prev_kv: false,
            })
            .unwrap(),
        );
    }
}

fn block(app: &mut Application, value: &SharedPayload, kind: Kind) -> f64 {
    let start = Instant::now();
    for i in 0..KEYS {
        let key = black_box(if matches!(kind, Kind::RangeMiss) {
            i + KEYS
        } else {
            i
        })
        .to_be_bytes();
        let operation = match kind {
            Kind::RangeHit | Kind::RangeMiss => Operation::Range {
                span: Span::Exact(&key),
                limit: 1,
                keys_only: false,
                count_only: false,
            },
            Kind::PutPrevious => Operation::Put {
                key: &key,
                value,
                prev_kv: true,
            },
            Kind::DeletePrevious => Operation::DeleteRange {
                span: Span::Exact(&key),
                prev_kv: true,
            },
        };
        drop(black_box(app.apply(operation).unwrap()));
    }
    let ns = start.elapsed().as_nanos() as f64 / f64::from(KEYS);
    // Reestablish identical hit cardinality outside the measured block.
    if matches!(kind, Kind::DeletePrevious) {
        populate(app, value);
    }
    ns
}

fn main() {
    let blocks: usize = std::env::args()
        .nth(1)
        .map(|arg| arg.parse().expect("blocks must be an integer"))
        .unwrap_or(1024);
    assert!((1..=100_000).contains(&blocks));
    println!("value_bytes,operation,ops_per_block,blocks,median_elapsed_ns_per_op");
    for value_bytes in [8, 256, 4096] {
        let value = SharedPayload::from_vec(vec![7; value_bytes], value_bytes).unwrap();
        for (label, kind) in [
            ("range_hit", Kind::RangeHit),
            ("range_miss", Kind::RangeMiss),
            ("put_previous", Kind::PutPrevious),
            ("delete_previous", Kind::DeletePrevious),
        ] {
            let mut app = Application::new(Limits {
                scan_entries: 1,
                delete_entries: 1,
                response_bytes: ENTRY_BYTES,
                change_bytes: 2 * ENTRY_BYTES,
            });
            populate(&mut app, &value);
            for _ in 0..16 {
                black_box(block(&mut app, &value, kind));
            }
            let mut samples: Vec<_> = (0..blocks)
                .map(|_| block(&mut app, &value, kind))
                .collect();
            samples.sort_by(f64::total_cmp);
            let median = samples[blocks / 2];
            println!("{value_bytes},{label},{KEYS},{blocks},{median:.1}");
        }
    }
}
