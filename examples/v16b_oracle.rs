//! Private line protocol for the Python differential runner.
use rabia_rs::PeerId;
use rabia_rs::batch::BatchId;
use rabia_rs::kv::RequestId;
use rabia_rs::payload::SharedPayload;
use rabia_rs::v16_application::{
    Applied, Entry, Error, Installed, Limits, Operation, OrderedApplication, Response, Span,
};
use std::borrow::Cow;
use std::io::{self, BufRead};

fn bytes(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut text = String::new();
    for byte in bytes {
        write!(text, "{byte:02x}").unwrap();
    }
    text
}

fn entries(entries: &[Entry]) -> String {
    entries
        .iter()
        .map(|entry| {
            format!(
                "{},{},{},{},{}",
                hex(&entry.key),
                entry
                    .value
                    .as_ref()
                    .map_or_else(String::new, |value| hex(value.as_slice())),
                entry.create_revision,
                entry.mod_revision,
                entry.version
            )
        })
        .collect::<Vec<_>>()
        .join(";")
}

fn flag(text: &str) -> bool {
    text.parse().unwrap()
}

fn apply(app: &mut OrderedApplication, operation: Operation<'_>) -> Result<Applied, Error> {
    let slot = app.next_slot();
    let batch = BatchId::new(
        PeerId(0),
        RequestId {
            client: 0,
            sequence: 0,
        },
        slot.0,
    );
    let Installed::Applied { mut results, .. } =
        app.install(slot, Some(batch), &[operation]).unwrap()
    else {
        unreachable!("the oracle issues unique singleton batches");
    };
    results.pop().unwrap()
}

fn main() -> io::Result<()> {
    // The oracle exercises small etcd traces. These limits are fixture settings.
    let mut app = OrderedApplication::new(Limits {
        scan_entries: 4096,
        delete_entries: 1024,
        response_bytes: 4 << 20,
        change_bytes: 4 << 20,
    });
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields: Vec<_> = line.split('\t').collect();
        let key = bytes(fields[1]);
        let result = if let ["put", _, data, prev_kv] = fields.as_slice() {
            let data = bytes(data);
            let len = data.len();
            let value = SharedPayload::from_vec(data, len).unwrap();
            apply(
                &mut app,
                Operation::Put {
                    key: &key,
                    value: &value,
                    prev_kv: flag(prev_kv),
                },
            )
        } else {
            let span = match fields[2] {
                "exact" => Span::Exact(&key),
                "from" => Span::From(&key),
                end => Span::HalfOpen {
                    start: &key,
                    end: Cow::Owned(bytes(end)),
                },
            };
            match fields.as_slice() {
                ["range", _, _, limit, keys_only, count_only] => apply(
                    &mut app,
                    Operation::Range {
                        span,
                        limit: limit.parse().unwrap(),
                        keys_only: flag(keys_only),
                        count_only: flag(count_only),
                    },
                ),
                ["delete", _, _, prev_kv] => apply(
                    &mut app,
                    Operation::DeleteRange {
                        span,
                        prev_kv: flag(prev_kv),
                    },
                ),
                _ => panic!("invalid differential input"),
            }
        };
        match result {
            Err(error) => println!("{}\terror\t{error:?}", app.revision()),
            Ok(applied) => {
                let reply = match applied.response {
                    Response::Range {
                        entries: values,
                        count,
                        more,
                    } => format!("range\t{count}\t{more}\t{}", entries(&values)),
                    Response::Put { previous } => format!("put\t{}", entries(previous.as_slice())),
                    Response::DeleteRange { deleted, previous } => {
                        format!("delete\t{deleted}\t{}", entries(&previous))
                    }
                };
                let changes = applied
                    .changes
                    .iter()
                    .map(|change| {
                        format!(
                            "{}/{}/{}/{}",
                            change.revision,
                            change.ordinal,
                            entries(change.before.as_slice()),
                            entries(change.after.as_slice())
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("|");
                println!("{}\t{reply}\t{changes}", applied.revision);
            }
        }
    }
    Ok(())
}
