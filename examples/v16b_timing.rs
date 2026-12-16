use rabia_rs::payload::SharedPayload;
use rabia_rs::v16_application::{Application, Limits, Operation, Span};
use std::{borrow::Cow, hint::black_box, time::Instant};

fn median(mut f: impl FnMut(), iterations: u32) -> f64 {
    for _ in 0..10_000 {
        f();
    }
    let mut samples = [0.0; 7];
    for sample in &mut samples {
        let start = Instant::now();
        for _ in 0..iterations {
            f();
        }
        *sample = start.elapsed().as_nanos() as f64 / f64::from(iterations);
    }
    samples.sort_by(f64::total_cmp);
    samples[3]
}

fn main() {
    println!("entries,operation,iterations_per_sample,median_ns");
    for n in [1_024u32, 131_072] {
        let mut app = Application::new(Limits {
            scan_entries: 1024,
            delete_entries: 1024,
            response_bytes: 1 << 20,
            change_bytes: 1 << 20,
        });
        let value = SharedPayload::from_vec(vec![7; 64], 64).unwrap();
        for i in 0..n {
            black_box(app.apply(Operation::Put {
                key: &i.to_be_bytes(),
                value: &value,
                prev_kv: false,
            }))
            .unwrap();
        }
        for (label, width, count_only) in [
            ("exact", 0, false),
            ("range_1_return_1", 1, false),
            ("range_256_return_1", 256, false),
            ("range_256_count_only", 256, true),
        ] {
            let iterations = 100_000;
            let elapsed = median(
                || {
                    let end = black_box(n);
                    let start = (end - width.max(1)).to_be_bytes();
                    let end = end.to_be_bytes();
                    let span = if width == 0 {
                        Span::Exact(&start)
                    } else {
                        Span::HalfOpen {
                            start: &start,
                            end: Cow::Borrowed(&end),
                        }
                    };
                    black_box(app.apply(Operation::Range {
                        span,
                        limit: 1,
                        keys_only: false,
                        count_only,
                    }))
                    .unwrap();
                },
                iterations,
            );
            println!("{n},{label},{iterations},{elapsed:.1}");
        }
    }
}
