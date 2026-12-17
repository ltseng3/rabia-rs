//! Experimental point-only serving adapter for measuring the actual ordered
//! application kernel. No V16 command/reply wire activation or new proof claim.
use super::v16_profile::{Stages, unix_ns};
use super::{AppWork, Handoff, Metrics, Origin, ReplyWork, invalid};
use crate::batch::DecodedBatch;
use crate::binary::{self, AppliedValue};
use crate::payload::SharedPayload;
use crate::request::Operation as LegacyOperation;
#[cfg(test)]
use crate::v16_application::{Installed, Operation, Response, Span};
use crate::v16_application::{
    Limits, OrderedApplication, OwnedPoint, PointAction, PointInstalled, PointKey,
};
use crate::v16_policy::Policy;
use crate::v16_wire::CommandLimits;
use std::{
    io,
    ops::Range,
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

enum Key {
    Binary(Range<usize>),
    Scalar([u8; 4]),
}

struct Point {
    tag: u8,
    key: Key,
    value: Option<SharedPayload>,
}

#[cfg(test)]
impl Point {
    fn operation<'a>(&'a self, body: &'a [u8]) -> Operation<'a> {
        let key = match &self.key {
            Key::Binary(range) => &body[range.clone()],
            Key::Scalar(bytes) => bytes.as_slice(),
        };
        match self.tag {
            0 => Operation::Range {
                span: Span::Exact(key),
                limit: 1,
                keys_only: false,
                count_only: false,
            },
            1 => Operation::Put {
                key,
                value: self.value.as_ref().expect("validated put"),
                prev_kv: true,
            },
            2 => Operation::DeleteRange {
                span: Span::Exact(key),
                prev_kv: true,
            },
            _ => unreachable!("validated point tag"),
        }
    }
}

/// One bounded, owner-local allocation for point descriptors. Offsets never
/// escape the decided command; values retain independent immutable owners.
struct Normalizer {
    points: Vec<Point>,
}

impl Normalizer {
    fn new() -> Self {
        Self {
            points: Vec::with_capacity(crate::MAX_BATCH),
        }
    }

    fn prepare(&mut self, requests: &DecodedBatch, policy: Policy) -> io::Result<()> {
        self.points.clear();
        match requests {
            DecodedBatch::Binary(body) => {
                let limits = policy.commands();
                let bytes = body.as_slice();
                if bytes.len() > limits.batch_bytes {
                    return Err(invalid("invalid decided point benchmark command"));
                }
                binary::visit_point_ranges(bytes, |tag, key, value| {
                    if self.points.len() == limits.operations
                        || !policy.accepts_point_fields(
                            &bytes[key.clone()],
                            value.clone().map(|r| &bytes[r]),
                        )
                    {
                        return false;
                    }
                    self.points.push(Point {
                        tag,
                        key: Key::Binary(key),
                        value: value.map(|r| {
                            SharedPayload::from_vec(bytes[r].to_vec(), limits.value_bytes)
                                .expect("validated point value")
                        }),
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
                    self.points.push(Point {
                        tag,
                        key: Key::Scalar(key.to_be_bytes()),
                        value: value.map(|v| {
                            SharedPayload::from_vec(v.to_be_bytes().to_vec(), MAX_VALUE).unwrap()
                        }),
                    });
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn operations<'a>(&'a self, requests: &'a DecodedBatch) -> Vec<Operation<'a>> {
        let body = match requests {
            DecodedBatch::Binary(body) => body.as_slice(),
            _ => &[],
        };
        self.points.iter().map(|p| p.operation(body)).collect()
    }

    // 5c control: retain the old two-vector shape, but move rather than
    // share the independently owned values into the consuming installer.
    fn take_operations(&mut self) -> Vec<Option<OwnedPoint>> {
        self.points
            .drain(..)
            .map(|point| {
                let key = match point.key {
                    Key::Binary(range) => PointKey::Binary {
                        start: range.start,
                        end: range.end,
                    },
                    Key::Scalar(bytes) => PointKey::Scalar(bytes),
                };
                let action = match point.tag {
                    0 => PointAction::Get,
                    1 => PointAction::Put(point.value.expect("validated put")),
                    2 => PointAction::Delete,
                    _ => unreachable!("validated tag"),
                };
                Some(OwnedPoint { key, action })
            })
            .collect()
    }
}

#[cfg(test)]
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
    let mut normalizer = Normalizer::new();
    let mut stages = Stages::new(metrics.v16_sample_every);
    let mut shape = [0u64; 9];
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
        let sample = stages.begin();
        normalizer.prepare(&requests, policy)?;
        let mut operations = normalizer.take_operations();
        let body = match &requests {
            DecodedBatch::Binary(body) => body.as_slice(),
            _ => &[],
        };
        stages.end(0, sample);
        if sample.is_some() {
            for point in &operations {
                let point = point.as_ref().expect("prepared point");
                match &point.action {
                    PointAction::Get => shape[0] += 1,
                    PointAction::Put(value) => {
                        shape[1] += 1;
                        shape[4] += value.as_slice().len() as u64;
                    }
                    PointAction::Delete => shape[2] += 1,
                }
                if let PointKey::Scalar(key) = &point.key {
                    shape[3] += key.len() as u64;
                }
            }
        }
        let install_start = Stages::next(sample);
        let local = batch.is_some_and(|id| id == origin.batch(id.sequence));
        let installed = application
            .install_owned_point_slot(
                slot.0,
                batch,
                &mut operations,
                body,
                crate::MAX_BATCH,
                local,
            )
            .map_err(|e| io::Error::other(format!("ordered point install: {e:?}")))?;
        let install_stage = match &installed {
            PointInstalled::Empty => 1,
            PointInstalled::Replay => 2,
            PointInstalled::Applied { .. } => 3,
        };
        stages.end(install_stage, install_start);
        let output_start = Stages::next(sample);
        let result = match installed {
            PointInstalled::Empty => None,
            PointInstalled::Replay => {
                metrics.batch_replays.fetch_add(1, Ordering::Relaxed);
                None
            }
            PointInstalled::Applied { batch, results } => {
                let mut replies = Vec::with_capacity(if local { results.len() } else { 0 });
                for result in results {
                    // These limits permit every validated point request under
                    // the existing global slot bound. An unexpected error is
                    // terminal, not a fabricated legacy success or absence.
                    let applied = result
                        .map_err(|e| io::Error::other(format!("ordered point result: {e:?}")))?;
                    if sample.is_some() {
                        shape[5] += applied.change_count as u64;
                        shape[6] += applied.entry_count as u64;
                        shape[7] += u64::from(local);
                        shape[8] += u64::from(!local);
                    }
                    if local {
                        replies.push(AppliedValue::from_payload(applied.value));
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
        // Release temporary value owners before potentially blocking on the reply queue.
        drop(operations);
        // Replay/error envelopes do not consume their inputs; drop here.
        normalizer.points.clear();
        stages.end(4, output_start);
        metrics
            .applied
            .store(application.next_slot().0, Ordering::Relaxed);
        metrics.executed.store(executed, Ordering::Relaxed);
        if let Some(result) = result {
            let send_start = Stages::next(sample);
            reply.blocking_send(result).map_err(io::Error::other)?;
            stages.end(5, send_start);
        }
        if stages.due() {
            stages.emit("ordered_apply");
            eprintln!("rabia_v16_shape unix_ns={} counts={shape:?}", unix_ns());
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
        let mut normalizer = Normalizer::new();
        normalizer.prepare(&decoded, policy()).unwrap();
        let ops = normalizer.operations(&decoded);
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
    fn normalization_reuses_bounded_storage_and_validates_before_install() {
        let mut normalizer = Normalizer::new();
        let capacity = normalizer.points.capacity();
        let body = binary::encode(
            &vec![BinaryOperation::Get { key: vec![7] }; crate::MAX_BATCH],
            crate::MAX_BATCH,
        )
        .unwrap();
        let decoded = DecodedBatch::Binary(
            SharedPayload::from_vec(body.clone(), binary::MAX_BATCH_BYTES).unwrap(),
        );
        normalizer.prepare(&decoded, policy()).unwrap();
        assert_eq!(normalizer.operations(&decoded).len(), crate::MAX_BATCH);
        let mut invalid_body = body;
        invalid_body.push(0);
        let invalid = DecodedBatch::Binary(
            SharedPayload::from_vec(invalid_body, binary::MAX_BATCH_BYTES).unwrap(),
        );
        assert!(normalizer.prepare(&invalid, policy()).is_err());
        normalizer.prepare(&DecodedBatch::Empty, policy()).unwrap();
        assert!(normalizer.points.is_empty());
        assert_eq!(normalizer.points.capacity(), capacity);
        normalizer.prepare(&decoded, policy()).unwrap();
        assert_eq!(normalizer.operations(&decoded).len(), crate::MAX_BATCH);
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
