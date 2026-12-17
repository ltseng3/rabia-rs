//! Experimental point-only serving adapter for measuring the actual ordered
//! application kernel. No V16 command/reply wire activation or new proof claim.
use super::v16_profile::{Stages, unix_ns};
use super::{AppWork, Handoff, Metrics, Origin, ReplyWork, invalid};
use crate::batch::DecodedBatch;
use crate::binary::{self, AppliedValue};
#[cfg(test)]
use crate::payload::SharedPayload;
use crate::request::Operation as LegacyOperation;
use crate::v16_application::{
    Limits, OrderedApplication, OwnedPoint, PointAction, PointInstalled, PointKey,
};
use crate::v16_policy::Policy;
use crate::v16_wire::CommandLimits;
use std::{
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

/// One bounded, owner-local descriptor allocation, consumed in place by
/// the verified installer. Binary offsets are relative to the current
/// immutable decided body; scalar keys are inline. Put values are independent
/// owners, never slices pinning a retained command.
struct Normalizer {
    points: Vec<Option<OwnedPoint>>,
}

impl Normalizer {
    fn new() -> Self {
        Self {
            points: Vec::with_capacity(crate::MAX_BATCH),
        }
    }

    fn prepare(&mut self, requests: &DecodedBatch, policy: Policy) -> io::Result<()> {
        self.points.clear();
        let result = self.prepare_inner(requests, policy);
        if result.is_err() {
            // A rejected body must not leave a usable prefix or retain
            // partially prepared values until the next slot.
            self.points.clear();
        }
        result
    }

    fn prepare_inner(&mut self, requests: &DecodedBatch, policy: Policy) -> io::Result<()> {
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
                    let action = match tag {
                        0 => PointAction::Get,
                        1 => PointAction::put_bytes(
                            &bytes[value.expect("validated put")],
                            limits.value_bytes,
                        )
                        .expect("validated point value"),
                        2 => PointAction::Delete,
                        _ => unreachable!("validated point tag"),
                    };
                    self.points.push(Some(OwnedPoint {
                        key: PointKey::Binary {
                            start: key.start,
                            end: key.end,
                        },
                        action,
                    }));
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
                    let (key, action) = match request.operation {
                        LegacyOperation::Get { key } => (key, PointAction::Get),
                        LegacyOperation::Put { key, value } => (
                            key,
                            PointAction::put_bytes(&value.to_be_bytes(), MAX_VALUE).unwrap(),
                        ),
                        LegacyOperation::Delete { key } => (key, PointAction::Delete),
                    };
                    self.points.push(Some(OwnedPoint {
                        key: PointKey::Scalar(key.to_be_bytes()),
                        action,
                    }));
                }
            }
        }
        Ok(())
    }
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
        let body = match &requests {
            DecodedBatch::Binary(body) => body.as_slice(),
            _ => &[],
        };
        stages.end(0, sample);
        if sample.is_some() {
            for point in &normalizer.points {
                let point = point.as_ref().expect("prepared point");
                match &point.action {
                    PointAction::Get => shape[0] += 1,
                    PointAction::Put(value) => {
                        shape[1] += 1;
                        shape[4] += value.as_slice().len() as u64;
                    }
                    PointAction::PutInline(value) => {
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
                &mut normalizer.points,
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
                executed += normalizer.points.len() as u64;
                local.then(|| ReplyWork::Applied {
                    batch,
                    replies,
                    queued: metrics.stamp(),
                })
            }
        };
        // Successful execution leaves vacant cells; replay leaves the owners.
        // Clear either case before potentially blocking on the reply queue.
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
        assert!(matches!(
            normalizer.points[0].as_ref().unwrap().action,
            PointAction::PutInline(_)
        ));
        assert!(matches!(
            normalizer.points[1].as_ref().unwrap().action,
            PointAction::Put(_)
        ));
        let DecodedBatch::Binary(command) = &decoded else {
            panic!("expected binary command");
        };
        let mut store = OrderedApplication::new(policy().application());
        let id = BatchId::new(
            PeerId(0),
            RequestId {
                client: 1,
                sequence: 2,
            },
            3,
        );
        let PointInstalled::Applied { results, .. } = store
            .install_owned_point_slot(
                0,
                Some(id),
                &mut normalizer.points,
                command.as_slice(),
                crate::MAX_BATCH,
                true,
            )
            .unwrap()
        else {
            panic!("expected applied");
        };
        assert!(normalizer.points.iter().all(Option::is_none));
        let replies: Vec<_> = results
            .into_iter()
            .map(|r| AppliedValue::from_payload(r.unwrap().value))
            .collect();
        assert_eq!(replies[0].as_bytes(), None);
        assert_eq!(replies[1].as_bytes(), Some(&[][..]));
        assert_eq!(replies[2].as_bytes(), Some(&vec![9; MAX_VALUE][..]));
        assert_eq!(replies[3].as_bytes(), replies[2].as_bytes());
        assert_eq!(store.revision(), 4);
        normalizer.prepare(&decoded, policy()).unwrap();
        assert_eq!(
            store
                .install_owned_point_slot(
                    1,
                    Some(id),
                    &mut normalizer.points,
                    command.as_slice(),
                    crate::MAX_BATCH,
                    true,
                )
                .unwrap(),
            PointInstalled::Replay
        );
        assert!(normalizer.points.iter().all(Option::is_some));
        assert_eq!(store.revision(), 4);
        normalizer.prepare(&DecodedBatch::Empty, policy()).unwrap();
        assert_eq!(
            store
                .install_owned_point_slot(
                    2,
                    None,
                    &mut normalizer.points,
                    &[],
                    crate::MAX_BATCH,
                    true,
                )
                .unwrap(),
            PointInstalled::Empty
        );
        assert_eq!(store.next_slot(), Slot(3));
    }

    #[test]
    fn normalization_reuses_bounded_storage_and_validates_before_install() {
        let mut normalizer = Normalizer::new();
        let capacity = normalizer.points.capacity();
        let allocation = normalizer.points.as_ptr();
        let body = binary::encode(
            &vec![BinaryOperation::Get { key: vec![7] }; crate::MAX_BATCH],
            crate::MAX_BATCH,
        )
        .unwrap();
        let decoded = DecodedBatch::Binary(
            SharedPayload::from_vec(body.clone(), binary::MAX_BATCH_BYTES).unwrap(),
        );
        normalizer.prepare(&decoded, policy()).unwrap();
        assert_eq!(normalizer.points.len(), crate::MAX_BATCH);
        assert!(normalizer.points.iter().all(Option::is_some));
        let mut invalid_body = body;
        invalid_body.push(0);
        let invalid = DecodedBatch::Binary(
            SharedPayload::from_vec(invalid_body, binary::MAX_BATCH_BYTES).unwrap(),
        );
        assert!(normalizer.prepare(&invalid, policy()).is_err());
        assert!(normalizer.points.is_empty());
        normalizer.prepare(&DecodedBatch::Empty, policy()).unwrap();
        assert!(normalizer.points.is_empty());
        assert_eq!(normalizer.points.capacity(), capacity);
        assert_eq!(normalizer.points.as_ptr(), allocation);
        normalizer.prepare(&decoded, policy()).unwrap();
        assert_eq!(normalizer.points.len(), crate::MAX_BATCH);
        assert!(normalizer.points.iter().all(Option::is_some));
        let DecodedBatch::Binary(command) = &decoded else {
            panic!("expected binary command");
        };
        let mut store = OrderedApplication::new(policy().application());
        let id = BatchId::new(
            PeerId(0),
            RequestId {
                client: 1,
                sequence: 2,
            },
            3,
        );
        store
            .install_owned_point_slot(
                0,
                Some(id),
                &mut normalizer.points,
                command.as_slice(),
                crate::MAX_BATCH,
                false,
            )
            .unwrap();
        assert!(normalizer.points.iter().all(Option::is_none));
        assert_eq!(normalizer.points.as_ptr(), allocation);
        normalizer.prepare(&decoded, policy()).unwrap();
        assert_eq!(normalizer.points.as_ptr(), allocation);
        assert_eq!(normalizer.points.capacity(), capacity);
        assert!(normalizer.points.iter().all(Option::is_some));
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
