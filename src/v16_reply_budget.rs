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
//!
//! The canonical command-position interface additionally charges bounded
//! per-image backing and scratch allowances; completion checks actual retained
//! vector/backing capacities. This is explicit accounting, not a heap theorem.

use crate::batch::BatchId;
use crate::payload::SharedPayload;
use crate::v16_application::{Applied, Change, Entry, Error, InstallError, Installed, Limits};
use crate::v16_application::{
    Operation, OrderedApplication, ReplyForm, ReplyShape, Response, logical_reply_bound, reply_form,
};
use crate::v16_policy::Policy;
use crate::v16_wire::{CommandBatch, WireError};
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
    InvalidCommand,
    TooLarge,
    Busy,
    /// Local allocation refused; not a deterministic application error.
    Allocation,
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

// A single-threaded test observation point immediately before the final
// permit owner is dropped. No production hook, layout change or atomic
// operation is introduced. The test does not infer ordering from polling.
#[cfg(test)]
impl Drop for ReplyCredit {
    fn drop(&mut self) {
        if Arc::strong_count(&self._permit) == 1 {
            tests::observe_last_credit_drop();
        }
    }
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
    charge: Option<PositionCharge>,
}

/// Owns the position array AND a group pin. The iterator allocation
/// is destroyed before credit, even after all elements have been moved
/// out or cancelled. No raw Vec or IntoIter can escape this wrapper.
pub struct ReservedPositions {
    positions: std::vec::IntoIter<UnboundReplyPosition>,
    credit: ReplyCredit,
}

impl ReservedPositions {
    pub(crate) fn group_credit(&self) -> ReplyCredit {
        self.credit.clone()
    }

    pub fn pop(&mut self) -> Option<UnboundReplyPosition> {
        self.next_back()
    }
}

impl Iterator for ReservedPositions {
    type Item = UnboundReplyPosition;

    fn next(&mut self) -> Option<Self::Item> {
        self.positions.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.positions.size_hint()
    }
}

impl DoubleEndedIterator for ReservedPositions {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.positions.next_back()
    }
}

impl ExactSizeIterator for ReservedPositions {}
impl std::iter::FusedIterator for ReservedPositions {}

/// The reservation for one immutable batch position after routing.
pub struct ReservedReplyPosition {
    batch: BatchId,
    offset: usize,
    pending: UnboundReplyPosition,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PositionFailure {
    Identity,
    ResourceBound,
}

/// Owns a rejected result and its reservation. Do not expose independent
/// consuming access to the result and credit: cancellation must drop the
/// result first, including its backing owners.
pub struct PositionMismatch {
    pub reason: PositionFailure,
    result: Result<Applied, Error>,
    position: ReservedReplyPosition,
}

impl PositionMismatch {
    pub fn result(&self) -> &Result<Applied, Error> {
        &self.result
    }

    pub fn position(&self) -> &ReservedReplyPosition {
        &self.position
    }
}

/// Field declaration order is intentional: Rust drops the result (including
/// its vectors and backing owners) before the last possible group credit.
pub struct PositionedReply {
    result: Result<Applied, Error>,
    position: ReservedReplyPosition,
}

pub struct PositionedEncodeFailure {
    pub error: EncodeError<crate::v16_wire::WireError>,
    pub reply: PositionedReply,
}

#[derive(Debug, Eq, PartialEq)]
pub enum EncodeError<E> {
    Encoder(E),
    LengthExceedsBound { reported: usize, bound: usize },
    LengthMismatch { reported: usize, expected: usize },
    Allocation,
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

    /// Instantaneous modeled charge, not RSS or a physical high-water mark.
    pub(crate) fn used_bytes(&self) -> usize {
        self.capacity - self.permits.available_permits()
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
    ) -> Result<ReservedPositions, ReserveError> {
        if !(1..=MAX_BATCH).contains(&operation_count) {
            return Err(ReserveError::InvalidOperationCount);
        }
        let transport_bytes =
            crate::v16_wire::reply_max_bytes(limits).ok_or(ReserveError::TooLarge)?;
        let total =
            position_bytes(transport_bytes, operation_count).ok_or(ReserveError::TooLarge)?;
        let reservation = self.try_reserve_group(limits, operation_count, total)?;
        let mut positions =
            crate::v16_wire::exact_vec(operation_count).map_err(|_| ReserveError::Allocation)?;
        for _ in 0..operation_count {
            positions.push(UnboundReplyPosition {
                credit: reservation.credit(),
                transport_bytes,
                charge: None,
            });
        }
        Ok(ReservedPositions {
            positions: positions.into_iter(),
            credit: reservation.credit,
        })
    }
}

/// Explicit charged units for one validated command position. Backing is
/// counted pessimistically per reference, without relying on sharing or
/// admission-time key presence. These are requested storage/credit units,
/// not allocator or channel resident memory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PositionCharge {
    shape: ReplyShape,
    key_bytes: usize,
    value_bytes: usize,
    response_bytes: usize,
    change_bytes: usize,
    frame_bytes: usize,
    backing_bytes: usize,
    scratch_bytes: usize,
    response_capacity: usize,
    change_capacity: usize,
    total: usize,
}

// Explicit allowance for spare capacity of the current Vec-based full
// result. Completion checks it; we do not assert a portable allocator or
// growth-factor theorem. The transient allocation proof is a later gate.
fn item_capacity(count: usize) -> Option<usize> {
    if count == 0 {
        Some(0)
    } else {
        count.max(4).checked_mul(2)
    }
}

impl PositionCharge {
    pub fn total_bytes(&self) -> usize {
        self.total
    }

    pub fn frame_bytes(&self) -> usize {
        self.frame_bytes
    }

    fn new(policy: Policy, form: ReplyForm) -> Option<Self> {
        let limits = policy.application();
        let fields = policy.commands();
        let logical = logical_reply_bound(form, limits, fields.key_bytes, fields.value_bytes)?;
        let shape = logical.shape;
        let response_bytes = logical.response_bytes;
        let change_bytes = logical.change_bytes;
        let frame_bytes = logical.frame_bytes;
        let response_capacity = if shape.fixed == 18 {
            0
        } else {
            item_capacity(shape.responses)?
        };
        let change_capacity = item_capacity(shape.changes)?;
        let backing = fields.key_bytes.checked_add(fields.value_bytes)?;

        // Charge backing separately from logical images. Two machine words
        // per Arc header plus Payload and fixed key/value owner records are
        // accounting units, not a guarantee of allocator overhead.
        let owner_bytes =
            size_of::<crate::payload::Payload>().checked_add(4 * size_of::<usize>())?;
        let backing_per_image = backing.checked_add(owner_bytes)?;
        // A keys-only Range never calls StoredValue::share for a
        // response image. Charge key backing and all owner overhead;
        // change and staged images still require full value backing.
        let response_backing = if shape.keys_only {
            fields.key_bytes.checked_add(owner_bytes)?
        } else {
            backing_per_image
        };
        let backing_bytes = shape
            .responses
            .checked_mul(response_backing)?
            .checked_add(shape.images.checked_mul(backing_per_image)?)?;
        // Only decoded Put has an independent value owner; Range and
        // Delete bounds borrow the already-accounted immutable body.
        let decoded_value_bytes = if matches!(form, ReplyForm::Put { .. }) {
            fields.value_bytes
        } else {
            0
        };
        // Delete preflight stages full images. Range has an output Vec;
        // count one additional item buffer for growth/handoff. Retain
        // all other conservative scratch and descriptor allowances.
        let scratch_bytes = item_capacity(shape.scratch_entries)?
            .checked_mul(size_of::<Entry>().checked_add(backing_per_image)?)?
            .checked_add(response_capacity.checked_mul(size_of::<Entry>())?)?
            .checked_add(change_capacity.checked_mul(size_of::<Change>())?)?
            .checked_add(fields.key_bytes.checked_mul(2)?)?
            .checked_add(decoded_value_bytes)?
            .checked_add(size_of::<Operation<'_>>())?
            .checked_add(crate::v16_wire::command_position_scratch_bytes())?
            .checked_add(size_of::<PositionCharge>())?
            .checked_add(owner_bytes)?;
        let total = size_of::<UnboundReplyPosition>()
            // Charge the group storage owner conservatively per position.
            .checked_add(size_of::<ReservedPositions>())?
            // These group owners are conservatively charged per position.
            .checked_add(size_of::<crate::v16_policy::PreparedOrigin>())?
            .checked_add(size_of::<crate::v16_policy::PendingOriginResults>())?
            .checked_add(size_of::<OriginReplies>())?
            .checked_add(size_of::<ReservedReplyPosition>())?
            .checked_add(size_of::<PositionedReply>())?
            .checked_add(size_of::<EncodedReply>())?
            .checked_add(size_of::<BudgetedCommand>())?
            .checked_add(size_of::<OwnedSemaphorePermit>())?
            .checked_add(2 * size_of::<usize>())?
            .checked_add(size_of::<Result<Applied, Error>>())?
            .checked_add(response_capacity.checked_mul(size_of::<Entry>())?)?
            .checked_add(change_capacity.checked_mul(size_of::<Change>())?)?
            .checked_add(response_bytes)?
            .checked_add(change_bytes)?
            .checked_add(backing_bytes)?
            .checked_add(scratch_bytes)?
            .checked_add(frame_bytes)?;
        Some(Self {
            shape,
            key_bytes: fields.key_bytes,
            value_bytes: fields.value_bytes,
            response_bytes,
            change_bytes,
            frame_bytes,
            backing_bytes,
            scratch_bytes,
            response_capacity,
            change_capacity,
            total,
        })
    }

    fn entry_bytes(&self, entry: &Entry) -> Option<usize> {
        if entry.key.len() > self.key_bytes
            || entry.value.as_ref().is_some_and(|v| {
                v.as_slice().len() > self.value_bytes || v.capacity() > self.value_bytes
            })
        {
            return None;
        }
        entry
            .key
            .len()
            .checked_add(entry.value.as_ref().map_or(0, |v| v.as_slice().len()))?
            .checked_add(24)
    }

    fn entries_bytes<'a>(&self, mut entries: impl Iterator<Item = &'a Entry>) -> Option<usize> {
        entries.try_fold(0usize, |n, entry| n.checked_add(self.entry_bytes(entry)?))
    }

    // Guard the bridge, not a deterministic application error. The full
    // result and credit are returned to the caller on failure.
    fn accepts(&self, result: &Result<Applied, Error>) -> bool {
        let Ok(applied) = result else {
            return true;
        };
        if applied.changes.len() > self.shape.changes
            || applied.changes.capacity() > self.change_capacity
        {
            return false;
        }
        let (responses, capacity, response_bytes) = match &applied.response {
            Response::Range { entries, .. } if self.shape.fixed == 30 => {
                if entries
                    .iter()
                    .any(|e| e.value.is_none() != self.shape.keys_only)
                {
                    return false;
                }
                (
                    entries.len(),
                    entries.capacity(),
                    self.entries_bytes(entries.iter()),
                )
            }
            Response::Put { previous } if self.shape.fixed == 18 => (
                usize::from(previous.is_some()),
                0,
                self.entries_bytes(previous.iter()),
            ),
            Response::DeleteRange { previous, .. } if self.shape.fixed == 29 => (
                previous.len(),
                previous.capacity(),
                self.entries_bytes(previous.iter()),
            ),
            _ => return false,
        };
        let images = applied
            .changes
            .iter()
            .flat_map(|c| c.before.iter().chain(c.after.iter()));
        let image_count = images.clone().count();
        responses <= self.shape.responses
            && capacity <= self.response_capacity
            && response_bytes.is_some_and(|n| n <= self.response_bytes)
            && image_count <= self.shape.images
            && self
                .entries_bytes(images)
                .is_some_and(|n| n <= self.change_bytes)
            && crate::v16_wire::encoded_reply_len(result).is_ok_and(|n| n <= self.frame_bytes)
    }
}

/// Calculate all charges before acquiring one group permit. The decoded
/// command is validated again against the negotiated policy, including total
/// and field lengths. No map, revision or current hit/miss is consulted.
pub fn command_position_charges(
    policy: Policy,
    command: &CommandBatch,
) -> Result<Vec<PositionCharge>, ReserveError> {
    if !policy.is_canonical() {
        return Err(ReserveError::InvalidCommand);
    }
    let count = policy
        .validate_binary(command.payload().as_slice())
        .map_err(|_| ReserveError::InvalidCommand)?;
    if command.operations().len() != count {
        return Err(ReserveError::InvalidCommand);
    }
    let mut charges = crate::v16_wire::exact_vec(count).map_err(|_| ReserveError::Allocation)?;
    for op in command.operations() {
        if let Operation::Put { value, .. } = &op
            && value.capacity() > policy.commands().value_bytes
        {
            return Err(ReserveError::TooLarge);
        }
        charges.push(PositionCharge::new(policy, reply_form(&op)).ok_or(ReserveError::TooLarge)?);
    }
    Ok(charges)
}

impl ReplyBudget {
    fn reserve_charges(
        &self,
        charges: &[Option<PositionCharge>],
    ) -> Result<ReservedPositions, ReserveError> {
        let total = charges
            .iter()
            .try_fold(0usize, |n, c| n.checked_add(c.as_ref()?.total))
            .filter(|&n| n <= self.capacity)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(ReserveError::TooLarge)?;
        let permit = Arc::clone(&self.permits)
            .try_acquire_many_owned(total)
            .map_err(|_| ReserveError::Busy)?;
        let credit = ReplyCredit {
            _permit: Arc::new(permit),
        };
        let mut positions =
            crate::v16_wire::exact_vec(charges.len()).map_err(|_| ReserveError::Allocation)?;
        for charge in charges {
            let charge = charge.ok_or(ReserveError::InvalidCommand)?;
            positions.push(UnboundReplyPosition {
                credit: credit.clone(),
                transport_bytes: charge.frame_bytes,
                charge: Some(charge),
            });
        }
        Ok(ReservedPositions {
            positions: positions.into_iter(),
            credit,
        })
    }
}

/// An immutable command plus its entire position-credit group. No partial
/// admission is exposed. The router must preserve this pairing through
/// subsequent splitting/coalescing and immutable BatchId assignment.
pub struct AdmittedCommand {
    // Both split owners retain independent pins.
    positions: ReservedPositions,
    command: BudgetedCommand,
}

/// The decoder's independent temporary value owners remain credited even
/// if every position is cancelled first. Permanent application state and
/// the separately retained command body have their own accounting.
pub struct BudgetedCommand {
    command: CommandBatch,
    _credit: ReplyCredit,
}

impl BudgetedCommand {
    pub fn command(&self) -> &CommandBatch {
        &self.command
    }
}

impl AdmittedCommand {
    pub(crate) fn command(&self) -> &CommandBatch {
        self.command.command()
    }

    pub(crate) fn empty_reply_group(&self) -> Result<OriginReplies, WireError> {
        OriginReplies::new(&self.positions)
    }

    /// Both returned owners independently pin their storage. Drop the
    /// drained position iterator promptly; it still owns its allocation.
    pub fn into_parts(self) -> (BudgetedCommand, ReservedPositions) {
        (self.command, self.positions)
    }
}

impl ReplyBudget {
    /// Reserve from the complete validated raw body BEFORE materializing
    /// independent Put values. The ingress body itself is caller-owned and
    /// must already have its separate retained-body credit.
    pub fn try_admit_command(
        &self,
        policy: Policy,
        body: SharedPayload,
    ) -> Result<AdmittedCommand, ReserveError> {
        self.try_admit_command_with_pool(policy, body, None)
    }

    pub(crate) fn try_admit_command_with_pool(
        &self,
        policy: Policy,
        body: SharedPayload,
        pool: Option<&Arc<crate::byte_pool::BytePool>>,
    ) -> Result<AdmittedCommand, ReserveError> {
        if !policy.is_canonical() {
            return Err(ReserveError::InvalidCommand);
        }
        let (forms, count) =
            crate::v16_wire::command_reply_forms(body.as_slice(), policy.commands())
                .map_err(|_| ReserveError::InvalidCommand)?;
        let forms = &forms[..count];
        // MAX_BATCH stack slots, independent of untrusted byte lengths.
        // No heap charge descriptors are created before acquiring credit.
        let mut charges = [None; MAX_BATCH];
        for (slot, form) in charges.iter_mut().zip(forms) {
            *slot = Some(PositionCharge::new(policy, *form).ok_or(ReserveError::TooLarge)?);
        }
        let positions = self.reserve_charges(&charges[..count])?;
        let command = CommandBatch::decode_with_value_pool(body, policy.commands(), pool).map_err(
            |error| {
                if error == WireError::Allocation {
                    ReserveError::Allocation
                } else {
                    ReserveError::InvalidCommand
                }
            },
        )?;
        if command.operations().len() != forms.len() {
            return Err(ReserveError::InvalidCommand);
        }
        for (form, operation) in forms.iter().zip(command.operations()) {
            if reply_form(&operation) != *form {
                return Err(ReserveError::InvalidCommand);
            }
            if let Operation::Put { value, .. } = operation
                && value.capacity() > policy.commands().value_bytes
            {
                return Err(ReserveError::TooLarge);
            }
        }
        // Nonempty validated command. Pin the group for decoded inputs
        // independently of the lifetime of its pending/output positions.
        let credit = positions.credit.clone();
        Ok(AdmittedCommand {
            command: BudgetedCommand {
                command,
                _credit: credit,
            },
            positions,
        })
    }
}

impl UnboundReplyPosition {
    /// Assign the consensus position when the router publishes the batch.
    pub fn bind(self, batch: BatchId, offset: usize) -> Result<ReservedReplyPosition, Box<Self>> {
        if offset >= MAX_BATCH {
            return Err(Box::new(self));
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
        let reason = if (self.batch, self.offset) != (batch, offset) {
            Some(PositionFailure::Identity)
        } else if self
            .pending
            .charge
            .is_some_and(|charge| !charge.accepts(&result))
        {
            Some(PositionFailure::ResourceBound)
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(Box::new(PositionMismatch {
                reason,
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
        match encode_exact(&self.result, self.position.pending.transport_bytes) {
            Ok((buffer, len)) => {
                // Consume all logical output before transferring its credit
                // to the encoded buffer. Never reacquire or release a permit.
                drop(self.result);
                Ok(EncodedReply {
                    buffer,
                    len,
                    _credit: self.position.pending.credit,
                })
            }
            Err(error) => Err(Box::new(PositionedEncodeFailure { error, reply: self })),
        }
    }
}

fn position_bytes(transport_bytes: usize, count: usize) -> Option<usize> {
    transport_bytes
        .checked_add(size_of::<ReservedPositions>())?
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
            Ok((buffer, len)) => {
                drop(self.result);
                Ok(EncodedReply {
                    buffer,
                    len,
                    _credit: self.credit,
                })
            }
            Err(error) => Err(EncodeFailure { error, reply: self }),
        }
    }
}

fn encode_exact(
    result: &Result<Applied, Error>,
    bound: usize,
) -> Result<(Box<[u8]>, usize), EncodeError<WireError>> {
    let expected = crate::v16_wire::encoded_reply_len(result).map_err(EncodeError::Encoder)?;
    if expected > bound {
        return Err(EncodeError::LengthExceedsBound {
            reported: expected,
            bound,
        });
    }
    let (buffer, len) = encode_fixed(expected, |out| crate::v16_wire::encode_reply(result, out))?;
    if len != expected {
        return Err(EncodeError::LengthMismatch {
            reported: len,
            expected,
        });
    }
    Ok((buffer, len))
}

// Intentionally use push within known spare capacity, not bulk resize.
#[allow(clippy::same_item_push)]
fn encode_fixed<E>(
    bound: usize,
    encoder: impl FnOnce(&mut [u8]) -> Result<usize, E>,
) -> Result<(Box<[u8]>, usize), EncodeError<E>> {
    let mut buffer = crate::v16_wire::exact_vec(bound).map_err(|_| EncodeError::Allocation)?;
    for _ in 0..bound {
        buffer.push(0);
    }
    // Length equals checked capacity: conversion does not reallocate.
    let mut buffer = buffer.into_boxed_slice();
    let len = encoder(&mut buffer).map_err(EncodeError::Encoder)?;
    if len > bound {
        return Err(EncodeError::LengthExceedsBound {
            reported: len,
            bound,
        });
    }
    Ok((buffer, len))
}

/// Ordered encoded reply frames and their array allocation. A distinct
/// pin ensures the array is destroyed before the group's credit returns.
pub struct OriginReplies {
    frames: Vec<EncodedReply>,
    _credit: ReplyCredit,
}

impl OriginReplies {
    pub(crate) fn new(positions: &ReservedPositions) -> Result<Self, WireError> {
        Ok(Self {
            frames: crate::v16_wire::exact_vec(positions.len())?,
            _credit: positions.group_credit(),
        })
    }

    pub(crate) fn push(&mut self, frame: EncodedReply) -> Result<(), WireError> {
        if self.frames.len() == self.frames.capacity() {
            return Err(WireError::Allocation);
        }
        self.frames.push(frame);
        Ok(())
    }

    // The source array and group pin remain owned until iteration
    // completes (including an early error). Each moved frame keeps its
    // chunk credit, and the destination independently pins its own array.
    pub(crate) fn transfer_frames(
        self,
        mut receive: impl FnMut(EncodedReply) -> Result<(), WireError>,
    ) -> Result<(), WireError> {
        let _credit = self._credit;
        for frame in self.frames {
            receive(frame)?;
        }
        Ok(())
    }

    pub(crate) fn reserved_bytes(&self) -> usize {
        self._credit._permit.num_permits()
    }

    pub fn frames(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        self.frames.iter().map(EncodedReply::as_bytes)
    }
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
    use crate::v16_application::{Application, Span};
    use crate::v16_wire::CommandLimits;
    use std::cell::RefCell;
    use tokio::sync::oneshot;

    std::thread_local! {
        static LAST_CREDIT_OBSERVER: RefCell<Option<Box<dyn FnOnce()>>> =
            const { RefCell::new(None) };
    }

    pub(super) fn observe_last_credit_drop() {
        let observer = LAST_CREDIT_OBSERVER.with(|slot| slot.borrow_mut().take());
        if let Some(observer) = observer {
            observer();
        }
    }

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

    fn canonical_policy() -> Policy {
        Policy::new(
            Limits {
                scan_entries: 32,
                delete_entries: 16,
                response_bytes: 4096,
                change_bytes: 8192,
            },
            CommandLimits {
                batch_bytes: 4096,
                operations: MAX_BATCH,
                key_bytes: 16,
                value_bytes: 32,
            },
        )
        .unwrap()
    }

    // A heap-backed value held only by a real application result. The
    // weak reference observes destruction of the Payload and its Vec, not
    // release of the Arc header (which the test itself keeps alive).
    fn isolated_result() -> (
        Result<Applied, Error>,
        std::sync::Weak<crate::payload::Payload>,
    ) {
        let value = SharedPayload::from_vec(vec![7; 32], 32).unwrap();
        let weak = value.weak();
        let mut app = Application::new(LIMITS);
        let result = app.apply(put(&value));
        assert!(result.is_ok());
        drop(app);
        drop(value);
        assert!(weak.upgrade().is_some());
        (result, weak)
    }

    fn observe_result_before_release(
        budget: &ReplyBudget,
        weak: std::sync::Weak<crate::payload::Payload>,
    ) {
        let permits = Arc::clone(&budget.permits);
        assert_eq!(permits.available_permits(), 0);
        LAST_CREDIT_OBSERVER.with(|slot| {
            assert!(
                slot.borrow_mut()
                    .replace(Box::new(move || {
                        assert!(weak.upgrade().is_none(), "result outlived its credit");
                        assert_eq!(permits.available_permits(), 0);
                    }))
                    .is_none()
            );
        });
    }

    fn assert_release_observed(budget: &ReplyBudget) {
        LAST_CREDIT_OBSERVER.with(|slot| assert!(slot.borrow().is_none()));
        assert_eq!(budget.permits.available_permits(), budget.capacity);
    }

    #[test]
    fn positioned_lifetime_destroys_result_before_last_credit() {
        let bound = crate::v16_wire::reply_max_bytes(LIMITS).unwrap();
        let capacity = group_charge(LIMITS, 1, position_bytes(bound, 1).unwrap()).unwrap();
        let budget = ReplyBudget::new(capacity).unwrap();
        for scenario in 0..5 {
            let mut pending = budget.try_reserve_positions(LIMITS, 1).unwrap();
            let mut position = pending.pop().unwrap().bind(batch(1), 0).ok().unwrap();
            drop(pending);
            let (result, weak) = isolated_result();
            observe_result_before_release(&budget, weak.clone());
            match scenario {
                0 => {
                    // Closed receiver returns the original owner.
                    let reply = position.complete(batch(1), 0, result).ok().unwrap();
                    let (sender, receiver) = oneshot::channel();
                    drop(receiver);
                    drop(sender.send(reply).err().unwrap());
                }
                1 => {
                    let failure = position.complete(batch(2), 0, result).err().unwrap();
                    assert_eq!(failure.reason, PositionFailure::Identity);
                    drop(failure);
                }
                2 => {
                    // A real completion guard failure; Put output cannot
                    // satisfy this Range shape.
                    position.pending.charge = PositionCharge::new(
                        canonical_policy(),
                        ReplyForm::Range {
                            exact: true,
                            limit: 0,
                            keys_only: false,
                            count_only: false,
                        },
                    );
                    assert!(position.pending.charge.is_some());
                    let failure = position.complete(batch(1), 0, result).err().unwrap();
                    assert_eq!(failure.reason, PositionFailure::ResourceBound);
                    drop(failure);
                }
                3 => {
                    position.pending.transport_bytes = 0;
                    let reply = position.complete(batch(1), 0, result).ok().unwrap();
                    let failure = reply.encode().err().unwrap();
                    assert!(matches!(
                        failure.error,
                        EncodeError::LengthExceedsBound { .. }
                    ));
                    assert!(weak.upgrade().is_some());
                    drop(failure);
                }
                _ => {
                    let reply = position.complete(batch(1), 0, result).ok().unwrap();
                    let encoded = reply.encode().ok().unwrap();
                    assert!(weak.upgrade().is_none());
                    assert_eq!(budget.permits.available_permits(), 0);
                    assert!(!encoded.as_bytes().is_empty());
                    // Simulate writer cancellation with only a prefix consumed.
                    let _prefix = &encoded.as_bytes()[..1];
                    drop(encoded);
                }
            }
            assert_release_observed(&budget);
        }
    }

    #[test]
    fn admitted_command_lifetime_retains_decoded_values_until_credit_release() {
        let policy = canonical_policy();
        let value = SharedPayload::from_vec(vec![7; 32], 32).unwrap();
        let command = CommandBatch::encode(&[put(&value)], policy.commands()).unwrap();
        let total = command_position_charges(policy, &command).unwrap()[0].total_bytes();
        let budget = ReplyBudget::new(total).unwrap();
        let admitted = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap();
        let Operation::Put { value, .. } = admitted.command.command().operations().next().unwrap()
        else {
            panic!("expected put");
        };
        let weak = value.weak();
        observe_result_before_release(&budget, weak);
        drop(admitted);
        assert_release_observed(&budget);
    }

    #[test]
    fn drained_position_storage_keeps_credit_until_destroyed() {
        let policy = canonical_policy();
        let value = SharedPayload::from_vec(vec![7; 32], 32).unwrap();
        let command = CommandBatch::encode(&[put(&value), put(&value)], policy.commands()).unwrap();
        let total = command_position_charges(policy, &command)
            .unwrap()
            .iter()
            .map(PositionCharge::total_bytes)
            .sum();
        let budget = ReplyBudget::new(total).unwrap();
        let (decoded, mut positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        drop(decoded);
        drop(positions.next().unwrap());
        drop(positions.pop().unwrap());
        assert_eq!(positions.len(), 0);
        assert_eq!(budget.permits.available_permits(), 0);
        assert!(matches!(
            budget.try_admit_command(policy, command.payload().share()),
            Err(ReserveError::Busy)
        ));
        drop(positions);
        assert_eq!(budget.permits.available_permits(), total);
    }

    #[test]
    fn exact_allocation_refusal_never_calls_encoder() {
        assert!(matches!(
            crate::v16_wire::exact_vec::<u8>(usize::MAX),
            Err(WireError::Allocation)
        ));
        let result = encode_fixed::<()>(usize::MAX, |_| panic!("encoder called after refusal"));
        assert!(matches!(result, Err(EncodeError::Allocation)));
        for count in [0, 1, 16, MAX_BATCH] {
            let values = crate::v16_wire::exact_vec::<PositionCharge>(count).unwrap();
            assert_eq!(values.capacity(), count);
            assert!(values.is_empty());
        }
    }

    #[test]
    fn canonical_allocation_failures_preserve_credit_and_result() {
        let policy = canonical_policy();
        let value = SharedPayload::from_vec(vec![7; 32], 32).unwrap();
        let command = CommandBatch::encode(&[put(&value)], policy.commands()).unwrap();
        let total = command_position_charges(policy, &command).unwrap()[0].total_bytes();
        let budget = ReplyBudget::new(total).unwrap();

        // Position array, retained descriptors, Put backing: fail each
        // remaining exact allocation independently before order.
        for successes in 0..3 {
            crate::v16_wire::fail_exact_vec_after(successes);
            assert!(matches!(
                budget.try_admit_command(policy, command.payload().share()),
                Err(ReserveError::Allocation)
            ));
            assert_eq!(budget.permits.available_permits(), total);
        }

        let (decoded, mut positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        let mut app = Application::new(policy.application());
        let result = app.apply(decoded.command().operations().next().unwrap());
        let expected = crate::v16_wire::encoded_reply_len(&result).unwrap();
        let pos = positions.next().unwrap().bind(batch(1), 0).ok().unwrap();
        drop(positions);
        drop(decoded);
        drop(app);
        let reply = pos.complete(batch(1), 0, result).ok().unwrap();
        crate::v16_wire::fail_exact_vec_after(0);
        let failure = reply.encode().err().unwrap();
        assert_eq!(failure.error, EncodeError::Allocation);
        assert_eq!(
            crate::v16_wire::encoded_reply_len(&failure.reply.result),
            Ok(expected)
        );
        assert_eq!(budget.permits.available_permits(), 0);
        drop(failure);
        assert_eq!(budget.permits.available_permits(), total);
    }

    #[test]
    fn full_batch_admission_preserves_every_position() {
        let policy = canonical_policy();
        let ops: Vec<_> = (0..MAX_BATCH)
            .map(|_| Operation::Range {
                span: Span::Exact(b"k"),
                limit: 0,
                keys_only: false,
                count_only: true,
            })
            .collect();
        let command = CommandBatch::encode(&ops, policy.commands()).unwrap();
        let total = command_position_charges(policy, &command)
            .unwrap()
            .iter()
            .map(PositionCharge::total_bytes)
            .sum();
        let budget = ReplyBudget::new(total).unwrap();
        let (decoded, mut positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        assert_eq!(decoded.command().operations().len(), MAX_BATCH);
        assert_eq!(positions.len(), MAX_BATCH);
        for _ in 0..MAX_BATCH {
            drop(positions.next().unwrap());
        }
        assert!(positions.next().is_none());
        drop(decoded);
        assert_eq!(budget.permits.available_permits(), 0);
        drop(positions);
        assert_eq!(budget.permits.available_permits(), total);
    }

    #[test]
    fn projected_and_count_only_ranges_omit_absent_value_backing() {
        let base = canonical_policy();
        let larger = Policy::new(
            base.application(),
            CommandLimits {
                value_bytes: 256,
                ..base.commands()
            },
        )
        .unwrap();
        let delta = larger.commands().value_bytes - base.commands().value_bytes;
        for count_only in [false, true] {
            let form = ReplyForm::Range {
                exact: false,
                limit: 0,
                keys_only: true,
                count_only,
            };
            let small = PositionCharge::new(base, form).unwrap();
            let big = PositionCharge::new(larger, form).unwrap();
            assert_eq!(small.backing_bytes, big.backing_bytes);
            assert_eq!(small.scratch_bytes, big.scratch_bytes);
            assert_eq!(small.total, big.total);
        }
        let full = ReplyForm::Range {
            exact: true,
            limit: 0,
            keys_only: false,
            count_only: false,
        };
        let small = PositionCharge::new(base, full).unwrap();
        let big = PositionCharge::new(larger, full).unwrap();
        assert_eq!(big.backing_bytes - small.backing_bytes, delta);
        assert_eq!(small.scratch_bytes, big.scratch_bytes);
        let put = ReplyForm::Put { prev_kv: false };
        let small = PositionCharge::new(base, put).unwrap();
        let big = PositionCharge::new(larger, put).unwrap();
        assert_eq!(big.scratch_bytes - small.scratch_bytes, delta);
        assert_eq!(big.backing_bytes - small.backing_bytes, 2 * delta);
    }

    #[test]
    fn keys_only_reservation_rejects_full_value_output() {
        let policy = canonical_policy();
        let value = SharedPayload::from_vec(vec![9; 32], 32).unwrap();
        let projected = Operation::Range {
            span: Span::Exact(b"k"),
            limit: 0,
            keys_only: true,
            count_only: false,
        };
        let command = CommandBatch::encode(&[projected], policy.commands()).unwrap();
        let total = command_position_charges(policy, &command).unwrap()[0].total_bytes();
        let budget = ReplyBudget::new(total).unwrap();
        let (decoded, mut positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        let mut app = Application::new(policy.application());
        app.apply(Operation::Put {
            key: b"k",
            value: &value,
            prev_kv: false,
        })
        .unwrap();
        let result = app.apply(Operation::Range {
            span: Span::Exact(b"k"),
            limit: 0,
            keys_only: false,
            count_only: false,
        });
        let position = positions.next().unwrap().bind(batch(1), 0).ok().unwrap();
        drop(positions);
        drop(decoded);
        let failure = position.complete(batch(1), 0, result).err().unwrap();
        assert_eq!(failure.reason, PositionFailure::ResourceBound);
        assert!(failure.result().is_ok());
        assert_eq!(budget.permits.available_permits(), 0);
        drop(failure);
        assert_eq!(budget.permits.available_permits(), total);
    }

    #[test]
    fn position_charge_diagnostic() {
        println!(
            "v16_adapter_layout max_batch={} position_owner={} charge_stack={} form_stack={}",
            MAX_BATCH,
            size_of::<ReservedPositions>(),
            size_of::<[Option<PositionCharge>; MAX_BATCH]>(),
            size_of::<[ReplyForm; MAX_BATCH]>()
        );
        // Illustrative wide policy only; not an activated runtime default.
        let policy = Policy::new(
            Limits {
                scan_entries: 128,
                delete_entries: 128,
                response_bytes: 512 * 1024,
                change_bytes: 1024 * 1024,
            },
            CommandLimits {
                batch_bytes: 8192,
                operations: MAX_BATCH,
                key_bytes: 64,
                value_bytes: 4096,
            },
        )
        .unwrap();
        for (name, form) in [
            (
                "count-only",
                ReplyForm::Range {
                    exact: false,
                    limit: 0,
                    keys_only: false,
                    count_only: true,
                },
            ),
            (
                "exact",
                ReplyForm::Range {
                    exact: true,
                    limit: 0,
                    keys_only: false,
                    count_only: false,
                },
            ),
            (
                "range-limit-4",
                ReplyForm::Range {
                    exact: false,
                    limit: 4,
                    keys_only: false,
                    count_only: false,
                },
            ),
            (
                "range-all",
                ReplyForm::Range {
                    exact: false,
                    limit: 0,
                    keys_only: false,
                    count_only: false,
                },
            ),
            (
                "keys-only",
                ReplyForm::Range {
                    exact: false,
                    limit: 0,
                    keys_only: true,
                    count_only: false,
                },
            ),
            ("put-no-prev", ReplyForm::Put { prev_kv: false }),
            ("put-prev", ReplyForm::Put { prev_kv: true }),
            (
                "delete-exact",
                ReplyForm::DeleteRange {
                    exact: true,
                    prev_kv: false,
                },
            ),
            (
                "delete-all-prev",
                ReplyForm::DeleteRange {
                    exact: false,
                    prev_kv: true,
                },
            ),
        ] {
            let c = PositionCharge::new(policy, form).unwrap();
            println!(
                "v16_position_charge shape={name} response={} changes={} backing={} scratch={} frame={} total={}",
                c.response_bytes,
                c.change_bytes,
                c.backing_bytes,
                c.scratch_bytes,
                c.frame_bytes,
                c.total
            );
            assert!(c.total >= c.frame_bytes);
        }
    }

    #[test]
    fn canonical_charges_distinguish_operation_shape_and_preserve_credit() {
        let policy = canonical_policy();
        let value = SharedPayload::from_vec(vec![0, 255, 1], 3).unwrap();
        let ops = [
            Operation::Range {
                span: Span::From(b"a"),
                limit: 0,
                keys_only: false,
                count_only: true,
            },
            Operation::Range {
                span: Span::Exact(b"a"),
                limit: 0,
                keys_only: false,
                count_only: false,
            },
            Operation::Range {
                span: Span::From(b"a"),
                limit: 0,
                keys_only: false,
                count_only: false,
            },
            Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            },
            Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: true,
            },
            Operation::DeleteRange {
                span: Span::From(b"a"),
                prev_kv: false,
            },
            Operation::DeleteRange {
                span: Span::From(b"a"),
                prev_kv: true,
            },
        ];
        let command = CommandBatch::encode(&ops, policy.commands()).unwrap();
        let charges = command_position_charges(policy, &command).unwrap();
        assert_eq!(charges.len(), ops.len());
        assert_eq!(charges[0].frame_bytes(), 30);
        assert!(charges[0].total_bytes() < charges[1].total_bytes());
        assert!(charges[1].total_bytes() < charges[2].total_bytes());
        assert_eq!(charges[3].frame_bytes(), 18);
        assert!(charges[3].total_bytes() < charges[4].total_bytes());
        assert_eq!(charges[5].frame_bytes(), 29);
        assert!(charges[5].total_bytes() < charges[6].total_bytes());
        let total = charges.iter().map(PositionCharge::total_bytes).sum();
        assert!(matches!(
            ReplyBudget::new(total - 1)
                .unwrap()
                .try_admit_command(policy, command.payload().share()),
            Err(ReserveError::TooLarge)
        ));
        let budget = ReplyBudget::new(total).unwrap();
        let (admitted, positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        assert!(admitted.command().payload().exact_eq(command.payload()));
        assert!(matches!(
            budget.try_admit_command(policy, command.payload().share()),
            Err(ReserveError::Busy)
        ));
        // Admission was on an empty map. Populate after reserving to ensure
        // execution-time state, not admission-time presence, drives results.
        let mut app = Application::new(policy.application());
        for key in [b"a", b"b", b"c"] {
            app.apply(Operation::Put {
                key,
                value: &value,
                prev_kv: false,
            })
            .unwrap();
        }
        let mut encoded = Vec::new();
        for (index, (pos, op)) in positions.zip(admitted.command().operations()).enumerate() {
            let result = app.apply(op);
            let expected = crate::v16_wire::encoded_reply_len(&result).unwrap();
            let mut old = vec![0; charges[index].frame_bytes()];
            let written = crate::v16_wire::encode_reply(&result, &mut old).unwrap();
            assert_eq!(written, expected);
            let id = batch(1 + index as u64 / 2);
            let offset = index % 2;
            let position = pos.bind(id, offset).ok().unwrap();
            let reply = position
                .complete(id, offset, result)
                .ok()
                .unwrap()
                .encode()
                .ok()
                .unwrap();
            assert_eq!(reply.buffer.len(), expected);
            assert_eq!(reply.as_bytes(), &old[..written]);
            encoded.push(reply);
        }
        while encoded.len() > 1 {
            encoded.pop();
            assert!(matches!(
                budget.try_admit_command(policy, command.payload().share()),
                Err(ReserveError::Busy)
            ));
        }
        drop(encoded);
        // Input values still live, so the group is not yet reclaimable.
        assert!(matches!(
            budget.try_admit_command(policy, command.payload().share()),
            Err(ReserveError::Busy)
        ));
        drop(admitted);
        assert!(
            budget
                .try_admit_command(policy, command.payload().share())
                .is_ok()
        );
    }

    #[test]
    fn shaped_completion_refuses_wrong_identity_and_unbounded_backing() {
        let policy = canonical_policy();
        let op = Operation::Range {
            span: Span::Exact(b"a"),
            limit: 0,
            keys_only: false,
            count_only: false,
        };
        let command = CommandBatch::encode(&[op], policy.commands()).unwrap();
        let total = command_position_charges(policy, &command).unwrap()[0].total_bytes();
        let budget = ReplyBudget::new(total).unwrap();
        let (admitted, mut positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        let pos = positions.pop().unwrap();
        drop(positions);
        drop(admitted);
        let pos = pos.bind(batch(1), 0).ok().unwrap();
        let failure = pos
            .complete(batch(2), 0, Err(Error::EmptyKey))
            .err()
            .unwrap();
        assert_eq!(failure.reason, PositionFailure::Identity);
        let mut app = Application::new(policy.application());
        let mut bytes = Vec::with_capacity(1024);
        bytes.push(7);
        let value = SharedPayload::from_vec(bytes, 1).unwrap();
        app.apply(Operation::Put {
            key: b"a",
            value: &value,
            prev_kv: false,
        })
        .unwrap();
        let result = app.apply(command.operations().next().unwrap());
        let failure = failure
            .position
            .complete(batch(1), 0, result)
            .err()
            .unwrap();
        assert_eq!(failure.reason, PositionFailure::ResourceBound);
        assert!(failure.result.is_ok());
        assert!(matches!(
            budget.try_admit_command(policy, command.payload().share()),
            Err(ReserveError::Busy)
        ));
        drop(failure);
        assert!(
            budget
                .try_admit_command(policy, command.payload().share())
                .is_ok()
        );
    }

    #[test]
    fn admission_failure_and_cancellation_are_atomic() {
        let policy = canonical_policy();
        let value = SharedPayload::from_vec(vec![5; 32], 32).unwrap();
        let command = CommandBatch::encode(
            &[
                Operation::Put {
                    key: b"a",
                    value: &value,
                    prev_kv: true,
                },
                Operation::DeleteRange {
                    span: Span::From(b"a"),
                    prev_kv: true,
                },
            ],
            policy.commands(),
        )
        .unwrap();
        let total = command_position_charges(policy, &command)
            .unwrap()
            .iter()
            .map(PositionCharge::total_bytes)
            .sum();
        let budget = ReplyBudget::new(total).unwrap();
        let raw = command.payload().as_slice();
        for n in 0..raw.len() {
            let body = SharedPayload::from_vec(raw[..n].to_vec(), n).unwrap();
            assert!(matches!(
                budget.try_admit_command(policy, body),
                Err(ReserveError::InvalidCommand)
            ));
            assert_eq!(budget.permits.available_permits(), total);
        }
        let mut trailing = raw.to_vec();
        trailing.push(0);
        let body = SharedPayload::from_vec(trailing, policy.commands().batch_bytes).unwrap();
        assert!(matches!(
            budget.try_admit_command(policy, body),
            Err(ReserveError::InvalidCommand)
        ));
        assert_eq!(budget.permits.available_permits(), total);
        let (decoded, mut positions) = budget
            .try_admit_command(policy, command.payload().share())
            .ok()
            .unwrap()
            .into_parts();
        let unbound = positions
            .pop()
            .unwrap()
            .bind(batch(1), MAX_BATCH)
            .err()
            .unwrap();
        drop(decoded);
        drop(positions);
        assert_eq!(budget.permits.available_permits(), 0);
        drop(unbound);
        assert_eq!(budget.permits.available_permits(), total);
    }

    #[test]
    fn shaped_results_fit_across_limits_spans_and_previous_flags() {
        let fields = canonical_policy().commands();
        let empty = SharedPayload::from_vec(Vec::new(), 0).unwrap();
        let value = SharedPayload::from_vec(vec![255; 32], 32).unwrap();
        for scan in [0, 1, 3, 32] {
            for delete in [0, 1, 3] {
                for response in [0, 24, 25, 57, 114, 4096] {
                    for change in [0, 25, 57, 114, 8192] {
                        let limits = Limits {
                            scan_entries: scan,
                            delete_entries: delete,
                            response_bytes: response,
                            change_bytes: change,
                        };
                        let policy = Policy::new(limits, fields).unwrap();
                        let mut app = Application::new(limits);
                        let budget = ReplyBudget::new(8 * 1024 * 1024).unwrap();
                        let mut sequence = 0;
                        let mut run = |op: Operation<'_>| {
                            let command = CommandBatch::encode(&[op], fields).unwrap();
                            let (admitted, mut positions) = budget
                                .try_admit_command(policy, command.payload().share())
                                .ok()
                                .unwrap()
                                .into_parts();
                            let result = app.apply(admitted.command().operations().next().unwrap());
                            let n = crate::v16_wire::encoded_reply_len(&result).unwrap();
                            let mut direct = vec![0; n];
                            assert_eq!(crate::v16_wire::encode_reply(&result, &mut direct), Ok(n));
                            let mut short = vec![0; n - 1];
                            assert_eq!(
                                crate::v16_wire::encode_reply(&result, &mut short),
                                Err(WireError::OutputTooSmall)
                            );
                            let id = batch(sequence);
                            sequence += 1;
                            let pos = positions.pop().unwrap().bind(id, 0).ok().unwrap();
                            let reply = pos.complete(id, 0, result).unwrap_or_else(|failure| {
                                panic!(
                                    "unexpected resource failure: {:?} {:?}",
                                    limits, failure.reason
                                )
                            });
                            let encoded = reply.encode().ok().unwrap();
                            assert_eq!(encoded.as_bytes(), direct);
                        };
                        for previous in [false, true] {
                            run(Operation::Put {
                                key: b"a",
                                value: &empty,
                                prev_kv: previous,
                            });
                            run(Operation::Put {
                                key: b"a",
                                value: &value,
                                prev_kv: previous,
                            });
                            run(Operation::Put {
                                key: b"b",
                                value: &empty,
                                prev_kv: previous,
                            });
                            for limit in [0, 1, 2] {
                                for (keys_only, count_only) in
                                    [(false, false), (true, false), (false, true), (true, true)]
                                {
                                    for span in [Span::Exact(b"a"), Span::From(b"a")] {
                                        run(Operation::Range {
                                            span,
                                            limit,
                                            keys_only,
                                            count_only,
                                        });
                                    }
                                }
                            }
                            run(Operation::DeleteRange {
                                span: Span::Exact(b"a"),
                                prev_kv: previous,
                            });
                            run(Operation::DeleteRange {
                                span: Span::From(b"a"),
                                prev_kv: previous,
                            });
                        }
                        assert_eq!(budget.permits.available_permits(), budget.capacity);
                    }
                }
            }
        }
    }

    #[test]
    fn shaped_admission_revalidates_policy_and_rejects_overflow() {
        let policy = canonical_policy();
        let command = CommandBatch::encode(
            &[Operation::Range {
                span: Span::From(b"abc"),
                limit: 0,
                keys_only: true,
                count_only: false,
            }],
            policy.commands(),
        )
        .unwrap();
        let smaller = Policy::new(
            policy.application(),
            CommandLimits {
                key_bytes: 1,
                ..policy.commands()
            },
        )
        .unwrap();
        assert_eq!(
            command_position_charges(smaller, &command),
            Err(ReserveError::InvalidCommand)
        );
        let point = Policy::point(policy.application(), policy.commands()).unwrap();
        assert_eq!(
            command_position_charges(point, &command),
            Err(ReserveError::InvalidCommand)
        );
        assert!(item_capacity(usize::MAX).is_none());
    }

    #[test]
    fn split_and_coalesced_positions_keep_the_correct_group_credit() {
        let bound = crate::v16_wire::reply_max_bytes(LIMITS).unwrap();
        let first_charge = group_charge(LIMITS, 2, position_bytes(bound, 2).unwrap()).unwrap();
        let second_charge = group_charge(LIMITS, 1, position_bytes(bound, 1).unwrap()).unwrap();
        let budget = ReplyBudget::new(first_charge + second_charge).unwrap();
        let mut first = budget.try_reserve_positions(LIMITS, 2).unwrap();
        let mut second = budget.try_reserve_positions(LIMITS, 1).unwrap();
        let first0 = first.next().unwrap().bind(batch(1), 0).ok().unwrap();
        let first1 = first.next().unwrap().bind(batch(2), 0).ok().unwrap();
        let second0 = second.next().unwrap().bind(batch(2), 1).ok().unwrap();
        drop(first);
        drop(second);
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
