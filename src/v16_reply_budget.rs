//! Local admission credits for the lifetime of ordered V16 reply groups.
//!
//! A charge covers the maximum logical entry bytes permitted by application
//! policy, the corresponding output item counts at a fixed size per item,
//! and the caller's upper bound on a coexisting fixed encoded buffer. It is
//! not a heap bound. Vector spare capacity, allocator and channel overhead,
//! clones of logical entries or backing allocations, and application or
//! encoding scratch are outside this accounting. Position reservations use
//! the V16 wire codec's frame bound. Live transport and queue integration
//! remain separate from this module.

use crate::batch::BatchId;
use crate::v16_application::{Applied, Change, Entry, Error, InstallError, Installed, Limits};
use crate::v16_application::{Operation, OrderedApplication};
use crate::{MAX_BATCH, Slot};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A group must reserve its worst-case charge before admission.
pub struct ReplyBudget {
    capacity: usize,
    permits: Arc<Semaphore>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReserveError {
    InvalidOperationCount,
    TooLarge,
    Busy,
}

/// A single-use reservation tied to the application policy and group size.
pub struct ReplyReservation {
    limits: Limits,
    operation_count: usize,
    transport_bytes: usize,
    credit: ReplyCredit,
}

/// A lifetime pin for the group's local pending or write work. A clone keeps
/// the same reservation alive and does not reserve another group's capacity.
#[derive(Clone)]
pub struct ReplyCredit {
    _permit: Arc<OwnedSemaphorePermit>,
}

/// Owns the ordered result and keeps its reservation until the last owner
/// drops it. Encoding transfers ownership of the credit to the encoded
/// reply. A borrow of the logical result permits inspecting its entries;
/// copies made outside the wrapper need their own ownership accounting.
pub struct BudgetedReply {
    result: Installed,
    transport_bytes: usize,
    credit: ReplyCredit,
}

/// Owns the fixed encoded buffer and its reservation until the writer drops
/// it. Only the prefix reported by the encoder is exposed for writing.
pub struct EncodedReply {
    buffer: Box<[u8]>,
    len: usize,
    _credit: ReplyCredit,
}

/// One admitted operation from a client group, before the router assigns a batch.
pub struct UnboundReplyPosition {
    credit: ReplyCredit,
    transport_bytes: usize,
}

/// The reservation for one immutable batch position after routing.
pub struct ReservedReplyPosition {
    batch: BatchId,
    offset: usize,
    pending: UnboundReplyPosition,
}

pub struct PositionMismatch {
    pub position: ReservedReplyPosition,
    pub result: Result<Applied, Error>,
}

pub struct PositionedReply {
    position: ReservedReplyPosition,
    result: Result<Applied, Error>,
}

pub struct PositionedEncodeFailure {
    pub error: EncodeError<crate::v16_wire::WireError>,
    pub reply: PositionedReply,
}

#[derive(Debug, Eq, PartialEq)]
pub enum EncodeError<E> {
    Encoder(E),
    LengthExceedsBound { reported: usize, bound: usize },
}

/// A transport encoding failure with the original applied result and credit.
pub struct EncodeFailure<E> {
    pub error: EncodeError<E>,
    pub reply: BudgetedReply,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReservedInstallError {
    ReservationMismatch,
    Install(InstallError),
}

impl ReplyBudget {
    pub fn new(capacity: usize) -> Option<Self> {
        if capacity == 0 || capacity > Semaphore::MAX_PERMITS || u32::try_from(capacity).is_err() {
            return None;
        }
        Some(Self {
            capacity,
            permits: Arc::new(Semaphore::new(capacity)),
        })
    }

    /// `transport_bytes` is the upper bound on additional chargeable encoded
    /// data that can coexist with the ordered result, including any framing.
    /// Local capacity refusal happens before submission and never becomes an
    /// ordered operation error or a reason to skip a decided operation.
    pub fn try_reserve_group(
        &self,
        limits: Limits,
        operation_count: usize,
        transport_bytes: usize,
    ) -> Result<ReplyReservation, ReserveError> {
        if !(1..=MAX_BATCH).contains(&operation_count) {
            return Err(ReserveError::InvalidOperationCount);
        }
        let charge = group_charge(limits, operation_count, transport_bytes)
            .filter(|&bytes| bytes <= self.capacity)
            .and_then(|bytes| u32::try_from(bytes).ok())
            .ok_or(ReserveError::TooLarge)?;
        let permit = Arc::clone(&self.permits)
            .try_acquire_many_owned(charge)
            .map_err(|_| ReserveError::Busy)?;
        Ok(ReplyReservation {
            limits,
            operation_count,
            transport_bytes,
            credit: ReplyCredit {
                _permit: Arc::new(permit),
            },
        })
    }

    /// Reserve once for a client group. The router may split these positions
    /// across batches or coalesce them with positions from other groups.
    pub fn try_reserve_positions(
        &self,
        limits: Limits,
        operation_count: usize,
    ) -> Result<Vec<UnboundReplyPosition>, ReserveError> {
        if !(1..=MAX_BATCH).contains(&operation_count) {
            return Err(ReserveError::InvalidOperationCount);
        }
        let transport_bytes =
            crate::v16_wire::reply_max_bytes(limits).ok_or(ReserveError::TooLarge)?;
        let total =
            position_bytes(transport_bytes, operation_count).ok_or(ReserveError::TooLarge)?;
        let reservation = self.try_reserve_group(limits, operation_count, total)?;
        Ok((0..operation_count)
            .map(|_| UnboundReplyPosition {
                credit: reservation.credit(),
                transport_bytes,
            })
            .collect())
    }
}

impl UnboundReplyPosition {
    /// Assign the consensus position when the router publishes the batch.
    pub fn bind(self, batch: BatchId, offset: usize) -> Result<ReservedReplyPosition, Self> {
        if offset >= MAX_BATCH {
            return Err(self);
        }
        Ok(ReservedReplyPosition {
            batch,
            offset,
            pending: self,
        })
    }
}

impl ReservedReplyPosition {
    pub fn complete(
        self,
        batch: BatchId,
        offset: usize,
        result: Result<Applied, Error>,
    ) -> Result<PositionedReply, Box<PositionMismatch>> {
        if (self.batch, self.offset) != (batch, offset) {
            return Err(Box::new(PositionMismatch {
                position: self,
                result,
            }));
        }
        Ok(PositionedReply {
            position: self,
            result,
        })
    }
}

impl PositionedReply {
    /// Encoding failure returns the same applied result and reserved position.
    pub fn encode(self) -> Result<EncodedReply, Box<PositionedEncodeFailure>> {
        match encode_fixed(self.position.pending.transport_bytes, |out| {
            crate::v16_wire::encode_reply(&self.result, out)
        }) {
            Ok((buffer, len)) => Ok(EncodedReply {
                buffer,
                len,
                _credit: self.position.pending.credit,
            }),
            Err(error) => Err(Box::new(PositionedEncodeFailure { error, reply: self })),
        }
    }
}

fn position_bytes(transport_bytes: usize, count: usize) -> Option<usize> {
    transport_bytes
        .checked_add(size_of::<ReservedReplyPosition>())?
        .checked_add(size_of::<PositionedReply>())?
        .checked_mul(count)
}

impl ReplyReservation {
    pub fn credit(&self) -> ReplyCredit {
        self.credit.clone()
    }

    /// Install an already admitted origin group and carry its result credit.
    /// Group mismatch is caller misuse, checked before any slot is consumed.
    /// Empty slots and batches without local recipients use ordered install
    /// directly. Their execution does not require reply capacity.
    pub fn install(
        self,
        application: &mut OrderedApplication,
        slot: Slot,
        batch: BatchId,
        operations: &[Operation<'_>],
    ) -> Result<BudgetedReply, ReservedInstallError> {
        if self.limits != application.reply_limits() || self.operation_count != operations.len() {
            return Err(ReservedInstallError::ReservationMismatch);
        }
        let result = application
            .install(slot, Some(batch), operations)
            .map_err(ReservedInstallError::Install)?;
        Ok(BudgetedReply {
            result,
            transport_bytes: self.transport_bytes,
            credit: self.credit,
        })
    }
}

impl BudgetedReply {
    pub fn result(&self) -> &Installed {
        &self.result
    }

    pub fn credit(&self) -> ReplyCredit {
        self.credit.clone()
    }

    /// Encode into exactly the declared transport-byte bound, including any
    /// framing. The encoder cannot grow this buffer. A returned length is
    /// checked before any prefix is exposed. A returned error releases the buffer
    /// and returns the same logical result, allowing a retry or cancellation
    /// without applying the operation again.
    pub fn encode<E>(
        self,
        encoder: impl FnOnce(&Installed, &mut [u8]) -> Result<usize, E>,
    ) -> Result<EncodedReply, EncodeFailure<E>> {
        match encode_fixed(self.transport_bytes, |out| encoder(&self.result, out)) {
            Ok((buffer, len)) => Ok(EncodedReply {
                buffer,
                len,
                _credit: self.credit,
            }),
            Err(error) => Err(EncodeFailure { error, reply: self }),
        }
    }
}

fn encode_fixed<E>(
    bound: usize,
    encoder: impl FnOnce(&mut [u8]) -> Result<usize, E>,
) -> Result<(Box<[u8]>, usize), EncodeError<E>> {
    let mut buffer = vec![0; bound].into_boxed_slice();
    let len = encoder(&mut buffer).map_err(EncodeError::Encoder)?;
    if len > bound {
        return Err(EncodeError::LengthExceedsBound {
            reported: len,
            bound,
        });
    }
    Ok((buffer, len))
}

impl EncodedReply {
    pub fn as_bytes(&self) -> &[u8] {
        &self.buffer[..self.len]
    }
}

fn group_charge(limits: Limits, operation_count: usize, transport_bytes: usize) -> Option<usize> {
    // Range and DeleteRange emit at most one response vector entry per
    // scanned key. A Put's optional previous entry is stored inline in the
    // result. DeleteRange emits at most one change per removed key and Put
    // emits one change with its before and after entries stored inline.
    let response_items = limits.scan_entries.checked_mul(size_of::<Entry>())?;
    let max_changes = limits.scan_entries.min(limits.delete_entries).max(1);
    let change_items = max_changes.checked_mul(size_of::<Change>())?;
    let operation_charge = size_of::<Result<Applied, Error>>()
        .checked_add(limits.response_bytes)?
        .checked_add(limits.change_bytes)?
        .checked_add(response_items)?
        .checked_add(change_items)?;
    size_of::<BudgetedReply>()
        .max(size_of::<EncodedReply>())
        .checked_add(operation_charge.checked_mul(operation_count)?)?
        .checked_add(transport_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PeerId;
    use crate::kv::RequestId;
    use crate::payload::SharedPayload;
    use crate::v16_application::{Response, Span};
    use tokio::sync::oneshot;

    const LIMITS: Limits = Limits {
        scan_entries: 3,
        delete_entries: 2,
        response_bytes: 128,
        change_bytes: 256,
    };

    fn batch(sequence: u64) -> BatchId {
        BatchId::new(
            PeerId(0),
            RequestId {
                client: 1,
                sequence: 0,
            },
            sequence,
        )
    }

    fn put(value: &SharedPayload) -> Operation<'_> {
        Operation::Put {
            key: b"key",
            value,
            prev_kv: true,
        }
    }

    #[test]
    fn split_and_coalesced_positions_keep_the_correct_group_credit() {
        let bound = crate::v16_wire::reply_max_bytes(LIMITS).unwrap();
        let first_charge = group_charge(LIMITS, 2, position_bytes(bound, 2).unwrap()).unwrap();
        let second_charge = group_charge(LIMITS, 1, position_bytes(bound, 1).unwrap()).unwrap();
        let budget = ReplyBudget::new(first_charge + second_charge).unwrap();
        let mut first = budget.try_reserve_positions(LIMITS, 2).unwrap().into_iter();
        let mut second = budget.try_reserve_positions(LIMITS, 1).unwrap().into_iter();
        let first0 = first.next().unwrap().bind(batch(1), 0).ok().unwrap();
        let first1 = first.next().unwrap().bind(batch(2), 0).ok().unwrap();
        let second0 = second.next().unwrap().bind(batch(2), 1).ok().unwrap();
        let mismatch = first1
            .complete(batch(2), 1, Err(Error::EmptyKey))
            .err()
            .unwrap();
        let encoded0 = first0
            .complete(batch(1), 0, Err(Error::EmptyKey))
            .ok()
            .unwrap()
            .encode()
            .ok()
            .unwrap();
        assert!(matches!(
            budget.try_reserve_positions(LIMITS, 1),
            Err(ReserveError::Busy)
        ));
        drop(encoded0);
        assert!(matches!(
            budget.try_reserve_positions(LIMITS, 1),
            Err(ReserveError::Busy)
        ));
        let encoded1 = mismatch
            .position
            .complete(batch(2), 0, mismatch.result)
            .ok()
            .unwrap()
            .encode()
            .ok()
            .unwrap();
        assert!(!encoded1.as_bytes().is_empty());
        drop(encoded1);
        let again = budget.try_reserve_positions(LIMITS, 2).unwrap();
        assert!(matches!(
            budget.try_reserve_positions(LIMITS, 1),
            Err(ReserveError::Busy)
        ));
        drop(second0);
        assert!(budget.try_reserve_positions(LIMITS, 1).is_ok());
        drop(again);
    }

    #[test]
    fn reservations_check_capacity_and_overflow_before_charging() {
        assert!(ReplyBudget::new(0).is_none());
        assert!(ReplyBudget::new(usize::MAX).is_none());
        let capacity = group_charge(LIMITS, 1, 17).unwrap();
        let budget = ReplyBudget::new(capacity).unwrap();
        for (count, transport_bytes, error) in [
            (0, 0, ReserveError::InvalidOperationCount),
            (MAX_BATCH + 1, 0, ReserveError::InvalidOperationCount),
            (1, usize::MAX, ReserveError::TooLarge),
            (1, 18, ReserveError::TooLarge),
        ] {
            assert!(matches!(
                budget.try_reserve_group(LIMITS, count, transport_bytes),
                Err(actual) if actual == error
            ));
        }
        assert!(matches!(
            budget.try_reserve_group(
                Limits {
                    scan_entries: usize::MAX,
                    ..LIMITS
                },
                1,
                0
            ),
            Err(ReserveError::TooLarge)
        ));
        let reservation = budget.try_reserve_group(LIMITS, 1, 17).unwrap();
        assert!(matches!(
            budget.try_reserve_group(LIMITS, 1, 17),
            Err(ReserveError::Busy)
        ));
        drop(reservation);
        assert!(budget.try_reserve_group(LIMITS, 1, 17).is_ok());
    }

    #[test]
    fn cancelled_receiver_does_not_end_pending_or_applied_reply_ownership() {
        let capacity = group_charge(LIMITS, 1, 0).unwrap();
        let budget = ReplyBudget::new(capacity).unwrap();
        let reservation = budget.try_reserve_group(LIMITS, 1, 0).unwrap();
        let pending = reservation.credit();
        let (sender, receiver) = oneshot::channel();
        drop(receiver);
        let mut app = OrderedApplication::new(LIMITS);
        let value = SharedPayload::from_vec(vec![1], 1).unwrap();
        let reply = reservation
            .install(&mut app, Slot(0), batch(1), &[put(&value)])
            .unwrap();
        assert_eq!(app.revision(), 2);
        let reply = sender.send(reply).unwrap_err();
        drop(pending);
        assert!(matches!(
            budget.try_reserve_group(LIMITS, 1, 0),
            Err(ReserveError::Busy)
        ));
        drop(reply);
        assert!(budget.try_reserve_group(LIMITS, 1, 0).is_ok());
    }

    #[test]
    fn credit_follows_ordered_result_and_transport_write() {
        let capacity = group_charge(LIMITS, 2, 16).unwrap();
        let budget = ReplyBudget::new(capacity).unwrap();
        let reservation = budget.try_reserve_group(LIMITS, 2, 16).unwrap();
        let mut app = OrderedApplication::new(LIMITS);
        let value = SharedPayload::from_vec(vec![1], 1).unwrap();
        let operations = [
            put(&value),
            Operation::Range {
                span: Span::Exact(b"key"),
                limit: 0,
                keys_only: false,
                count_only: false,
            },
        ];
        let reply = reservation
            .install(&mut app, Slot(0), batch(1), &operations)
            .unwrap();
        let (sender, mut receiver) = oneshot::channel();
        assert!(sender.send(reply).is_ok());
        let reply = receiver.try_recv().unwrap();
        let Installed::Applied { results, .. } = reply.result() else {
            panic!("expected applied results");
        };
        assert_eq!(results[0].as_ref().unwrap().revision, 2);
        assert!(matches!(
            &results[1].as_ref().unwrap().response,
            Response::Range { count: 1, .. }
        ));
        let writing = reply.credit();
        drop(reply);
        assert!(matches!(
            budget.try_reserve_group(LIMITS, 2, 16),
            Err(ReserveError::Busy)
        ));
        // Replica application remains independent of this local budget.
        assert_eq!(app.install(Slot(1), None, &[]), Ok(Installed::Empty));
        assert_eq!(
            app.install(Slot(2), Some(batch(1)), &operations),
            Ok(Installed::Replay)
        );
        drop(writing);
        assert!(budget.try_reserve_group(LIMITS, 2, 16).is_ok());
    }

    #[test]
    fn bounded_encoding_retains_credit_and_never_changes_applied_state() {
        let transport_bytes = 4;
        let capacity = group_charge(LIMITS, 1, transport_bytes).unwrap();
        let budget = ReplyBudget::new(capacity).unwrap();
        let reservation = budget
            .try_reserve_group(LIMITS, 1, transport_bytes)
            .unwrap();
        let mut app = OrderedApplication::new(LIMITS);
        let value = SharedPayload::from_vec(vec![1], 1).unwrap();
        let reply = reservation
            .install(&mut app, Slot(0), batch(1), &[put(&value)])
            .unwrap();
        let oversized = reply
            .encode::<()>(|_, buffer| {
                assert_eq!(buffer.len(), transport_bytes);
                assert!(buffer.get_mut(..transport_bytes + 1).is_none());
                Ok(transport_bytes + 1)
            })
            .err()
            .unwrap();
        assert_eq!(
            oversized.error,
            EncodeError::LengthExceedsBound {
                reported: transport_bytes + 1,
                bound: transport_bytes,
            }
        );
        let failed = oversized
            .reply
            .encode(|_, _| Err("encoding failed"))
            .err()
            .unwrap();
        assert_eq!(failed.error, EncodeError::Encoder("encoding failed"));
        assert!(matches!(
            budget.try_reserve_group(LIMITS, 1, transport_bytes),
            Err(ReserveError::Busy)
        ));
        assert_eq!(app.revision(), 2);
        assert_eq!(app.next_slot(), Slot(1));

        let encoded = failed
            .reply
            .encode::<()>(|result, buffer| {
                let Installed::Applied { results, .. } = result else {
                    panic!("expected applied results");
                };
                let applied = results[0].as_ref().unwrap();
                assert_eq!(applied.revision, 2);
                assert!(matches!(applied.response, Response::Put { previous: None }));
                buffer[..3].copy_from_slice(b"ack");
                Ok(3)
            })
            .ok()
            .unwrap();
        let (sender, mut receiver) = oneshot::channel();
        assert!(sender.send(encoded).is_ok());
        assert!(matches!(
            budget.try_reserve_group(LIMITS, 1, transport_bytes),
            Err(ReserveError::Busy)
        ));
        let encoded = receiver.try_recv().unwrap();
        assert_eq!(encoded.as_bytes(), b"ack");
        drop(encoded);
        assert!(budget.try_reserve_group(LIMITS, 1, transport_bytes).is_ok());
    }

    #[test]
    fn mismatched_reservation_does_not_install_or_strand_credit() {
        let capacity = group_charge(LIMITS, 1, 0).unwrap();
        let budget = ReplyBudget::new(capacity).unwrap();
        let mut app = OrderedApplication::new(LIMITS);
        let value = SharedPayload::from_vec(vec![1], 1).unwrap();
        let bad_limits = Limits {
            response_bytes: LIMITS.response_bytes - 1,
            ..LIMITS
        };
        for (limits, count) in [(bad_limits, 1), (LIMITS, 0)] {
            let reservation = budget.try_reserve_group(limits, 1, 0).unwrap();
            let operations = [put(&value)];
            assert!(matches!(
                reservation.install(&mut app, Slot(0), batch(1), &operations[..count]),
                Err(ReservedInstallError::ReservationMismatch)
            ));
            assert_eq!(app.next_slot(), Slot(0));
            assert_eq!(app.revision(), 1);
        }
        assert!(budget.try_reserve_group(LIMITS, 1, 0).is_ok());
    }
}
