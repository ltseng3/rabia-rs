//! Experimental point-only serving adapter for measuring the actual ordered
//! application kernel. No V16 command/reply wire activation or new proof claim.
use super::{AppWork, Handoff, Metrics, Origin, ReplyWork, invalid};
use crate::batch::DecodedBatch;
use crate::binary::{self, AppliedValue};
use crate::payload::SharedPayload;
use crate::request::Operation as LegacyOperation;
use crate::v16_application::{Installed, Limits, Operation, OrderedApplication, Response, Span};
use crate::v16_policy::Policy;
use crate::v16_wire::CommandLimits;
use std::{
    borrow::Cow,
    io,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::mpsc;

pub(super) const MAX_KEY: usize = 64;
pub(super) const MAX_VALUE: usize = 4096;
const ENTRY_BYTES: usize = MAX_KEY + MAX_VALUE + 24;

pub(super) fn policy() -> Policy {
    Policy::point(
        Limits {
            scan_entries: 1,
            delete_entries: 1,
            response_bytes: ENTRY_BYTES,
            change_bytes: 2 * ENTRY_BYTES,
        },
        CommandLimits {
            batch_bytes: binary::MAX_BATCH_BYTES,
            operations: crate::MAX_BATCH,
            key_bytes: MAX_KEY,
            value_bytes: MAX_VALUE,
        },
    )
    .expect("fixed point benchmark policy")
}

pub(super) fn validate(bytes: &[u8], policy: Policy) -> io::Result<usize> {
    if policy.is_canonical() {
        return Err(invalid("canonical V16 client transport inactive"));
    }
    policy
        .validate_binary(bytes)
        .map_err(|_| invalid("invalid point benchmark command"))
}

struct Point<'a> {
    tag: u8,
    key: Cow<'a, [u8]>,
    value: Option<SharedPayload>,
}

impl Point<'_> {
    fn operation(&self) -> Operation<'_> {
        match self.tag {
            0 => Operation::Range {
                span: Span::Exact(&self.key),
                limit: 1,
                keys_only: false,
                count_only: false,
            },
            1 => Operation::Put {
                key: &self.key,
                value: self.value.as_ref().expect("validated put"),
                prev_kv: true,
            },
            2 => Operation::DeleteRange {
                span: Span::Exact(&self.key),
                prev_kv: true,
            },
            _ => unreachable!("validated point tag"),
        }
    }
}

fn normalize(requests: &DecodedBatch, policy: Policy) -> io::Result<Vec<Point<'_>>> {
    let mut points = Vec::with_capacity(requests.len());
    match requests {
        DecodedBatch::Binary(body) => {
            let limits = policy.commands();
            if body.as_slice().len() > limits.batch_bytes || requests.len() > limits.operations {
                return Err(invalid("invalid decided point benchmark command"));
            }
            binary::visit_points(body.as_slice(), |tag, key, value| {
                if !policy.accepts_point_fields(key, value) {
                    return false;
                }
                points.push(Point {
                    tag,
                    key: Cow::Borrowed(key),
                    value: value
                        .map(|v| SharedPayload::from_vec(v.to_vec(), limits.value_bytes).unwrap()),
                });
                true
            })
            .map_err(|_| invalid("invalid decided point benchmark command"))?;
        }
        DecodedBatch::V16(_) => return Err(invalid("canonical V16 backend inactive")),
        _ => {
            if !requests.is_empty() && !policy.accepts_scalar(requests.len()) {
                return Err(invalid("invalid decided scalar benchmark command"));
            }
            for request in requests.as_slice() {
                let (tag, key, value) = match request.operation {
                    LegacyOperation::Get { key } => (0, key, None),
                    LegacyOperation::Put { key, value } => (1, key, Some(value)),
                    LegacyOperation::Delete { key } => (2, key, None),
                };
                points.push(Point {
                    tag,
                    key: Cow::Owned(key.to_be_bytes().to_vec()),
                    value: value.map(|v| {
                        SharedPayload::from_vec(v.to_be_bytes().to_vec(), MAX_VALUE).unwrap()
                    }),
                });
            }
        }
    }
    Ok(points)
}

fn project(response: Response) -> AppliedValue {
    let entry = match response {
        Response::Range { entries, .. } => entries.into_iter().next(),
        Response::Put { previous } => previous,
        Response::DeleteRange { previous, .. } => previous.into_iter().next(),
    };
    AppliedValue::from_payload(entry.and_then(|entry| entry.value))
}

pub(super) fn run(
    mut rx: mpsc::Receiver<AppWork>,
    reply: mpsc::Sender<ReplyWork>,
    metrics: Arc<Metrics>,
    origin: Origin,
    policy: Policy,
) -> io::Result<()> {
    if policy.is_canonical() {
        return Err(invalid("canonical V16 backend inactive"));
    }
    let mut application = OrderedApplication::new(policy.application());
    let mut executed = 0;
    while let Some(AppWork {
        slot,
        batch,
        requests,
        queued,
    }) = rx.blocking_recv()
    {
        metrics.observe(Handoff::Apply, queued);
        // All fields, including learned/catch-up bodies, are checked before
        // advancing the installer. Correct origins reject invalid groups.
        let points = normalize(&requests, policy)?;
        let operations: Vec<_> = points.iter().map(Point::operation).collect();
        let installed = application
            .install(slot, batch, &operations)
            .map_err(|e| io::Error::other(format!("ordered point install: {e:?}")))?;
        let result = match installed {
            Installed::Empty => None,
            Installed::Replay => {
                metrics.batch_replays.fetch_add(1, Ordering::Relaxed);
                None
            }
            Installed::Applied { batch, results } => {
                let local = batch == origin.batch(batch.sequence);
                let mut replies = Vec::with_capacity(if local { results.len() } else { 0 });
                for result in results {
                    // These limits permit every validated point request under
                    // the existing global slot bound. An unexpected error is
                    // terminal, not a fabricated legacy success or absence.
                    let applied = result
                        .map_err(|e| io::Error::other(format!("ordered point result: {e:?}")))?;
                    if local {
                        replies.push(project(applied.response));
                    }
                }
                executed += operations.len() as u64;
                local.then(|| ReplyWork::Applied {
                    batch,
                    replies,
                    queued: metrics.stamp(),
                })
            }
        };
        metrics
            .applied
            .store(application.next_slot().0, Ordering::Relaxed);
        metrics.executed.store(executed, Ordering::Relaxed);
        if let Some(result) = result {
            reply.blocking_send(result).map_err(io::Error::other)?;
        }
    }
    Err(invalid("application channel closed"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::BatchId;
    use crate::binary::BinaryOperation;
    use crate::request::RequestId;
    use crate::{PeerId, Slot};

    #[test]
    fn bounded_point_projection_preserves_order_and_replay() {
        let key = vec![0, 255];
        let body = binary::encode(
            &[
                BinaryOperation::Put {
                    key: key.clone(),
                    value: vec![],
                },
                BinaryOperation::Put {
                    key: key.clone(),
                    value: vec![9; MAX_VALUE],
                },
                BinaryOperation::Get { key: key.clone() },
                BinaryOperation::Delete { key },
            ],
            4,
        )
        .unwrap();
        let decoded =
            DecodedBatch::Binary(SharedPayload::from_vec(body, binary::MAX_BATCH_BYTES).unwrap());
        let points = normalize(&decoded, policy()).unwrap();
        let ops: Vec<_> = points.iter().map(Point::operation).collect();
        let mut store = OrderedApplication::new(policy().application());
        let id = BatchId::new(
            PeerId(0),
            RequestId {
                client: 1,
                sequence: 2,
            },
            3,
        );
        let Installed::Applied { results, .. } = store.install(Slot(0), Some(id), &ops).unwrap()
        else {
            panic!("expected applied");
        };
        let replies: Vec<_> = results
            .into_iter()
            .map(|r| project(r.unwrap().response))
            .collect();
        assert_eq!(replies[0].as_bytes(), None);
        assert_eq!(replies[1].as_bytes(), Some(&[][..]));
        assert_eq!(replies[2].as_bytes(), Some(&vec![9; MAX_VALUE][..]));
        assert_eq!(replies[3].as_bytes(), replies[2].as_bytes());
        assert_eq!(store.revision(), 4);
        assert_eq!(
            store.install(Slot(1), Some(id), &ops).unwrap(),
            Installed::Replay
        );
        assert_eq!(store.revision(), 4);
        assert_eq!(store.install(Slot(2), None, &[]).unwrap(), Installed::Empty);
        assert_eq!(store.next_slot(), Slot(3));
    }

    #[test]
    fn rejects_empty_oversized_and_trailing_fields() {
        for (key, value) in [
            (vec![], vec![]),
            (vec![1; MAX_KEY + 1], vec![]),
            (vec![1], vec![2; MAX_VALUE + 1]),
        ] {
            let body = binary::encode(&[BinaryOperation::Put { key, value }], 1).unwrap();
            assert!(validate(&body, policy()).is_err());
        }
        let mut body = binary::encode(&[BinaryOperation::Get { key: vec![1] }], 1).unwrap();
        assert!(validate(&body, policy()).is_ok());
        body.push(0);
        assert!(validate(&body, policy()).is_err());
    }
}
