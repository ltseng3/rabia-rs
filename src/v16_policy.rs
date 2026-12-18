//! Deterministic V16 policy to compare across peers before enabling a backend.
use crate::batch::BatchId;
use crate::payload::SharedPayload;
use crate::v16_application::{
    CanonicalInstallError, CanonicalOrder, Discarded, Installed, Limits, Operation, OriginStart,
    Span,
};
use crate::v16_reply_budget::{
    AdmittedCommand, OriginReplies, ReplyBudget, ReserveError, ReservedPositions,
};
use crate::v16_wire::{CommandBatch, CommandLimits, WireError, reply_max_bytes, validate_command};
use crate::{MAX_BATCH, Slot, binary};

const POLICY_MAGIC: [u8; 4] = *b"RV16";
const POLICY_FIELDS: usize = 8;
const POLICY_BYTES: usize = POLICY_MAGIC.len() + 3 + POLICY_FIELDS * size_of::<u32>();
const POLICY_VERSION: u8 = 2;
const POINT_CODEC_VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CommandFormat {
    Point,
    Canonical,
}

/// A validated policy. It deliberately has no default or local admission settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Policy {
    application: Limits,
    commands: CommandLimits,
    format: CommandFormat,
    peer_bytes: [u8; POLICY_BYTES],
}

impl Policy {
    pub fn new(application: Limits, commands: CommandLimits) -> Option<Self> {
        Self::with_format(application, commands, CommandFormat::Canonical)
    }

    /// The legacy point format is only for the benchmark adapter.
    pub(crate) fn point(application: Limits, commands: CommandLimits) -> Option<Self> {
        let entry = commands
            .key_bytes
            .checked_add(commands.value_bytes)?
            .checked_add(24)?;
        // Scalar keys/values are fixed 4/8-byte fields. Point compatibility
        // must permit every validated operation including full change images.
        if commands.key_bytes < 4
            || commands.value_bytes < 8
            || application.scan_entries < 1
            || application.delete_entries < 1
            || application.response_bytes < entry
            || application.change_bytes < entry.checked_mul(2)?
        {
            return None;
        }
        Self::with_format(application, commands, CommandFormat::Point)
    }

    fn with_format(
        application: Limits,
        commands: CommandLimits,
        format: CommandFormat,
    ) -> Option<Self> {
        if !(1..=MAX_BATCH).contains(&commands.operations)
            || commands.batch_bytes < crate::v16_wire::MIN_COMMAND_BYTES
            || commands.batch_bytes > binary::MAX_BATCH_BYTES
            || commands.key_bytes == 0
            || commands.key_bytes > commands.batch_bytes
            || commands.value_bytes > commands.batch_bytes
        {
            return None;
        }
        reply_max_bytes(application)?;
        let mut peer_bytes = [0; POLICY_BYTES];
        peer_bytes[..4].copy_from_slice(&POLICY_MAGIC);
        peer_bytes[4] = POLICY_VERSION;
        let (kind, version) = match format {
            CommandFormat::Point => (0, POINT_CODEC_VERSION),
            CommandFormat::Canonical => (1, crate::v16_wire::VERSION),
        };
        peer_bytes[5] = kind;
        peer_bytes[6] = version;
        let fields = [
            application.scan_entries,
            application.delete_entries,
            application.response_bytes,
            application.change_bytes,
            commands.batch_bytes,
            commands.operations,
            commands.key_bytes,
            commands.value_bytes,
        ];
        for (out, field) in peer_bytes[7..]
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(fields)
        {
            *out = u32::try_from(field).ok()?.to_be_bytes();
        }
        Some(Self {
            application,
            commands,
            format,
            peer_bytes,
        })
    }

    pub fn application(&self) -> Limits {
        self.application
    }

    pub fn commands(&self) -> CommandLimits {
        self.commands
    }

    pub(crate) fn is_canonical(&self) -> bool {
        self.format == CommandFormat::Canonical
    }

    /// Structural validation only; state-dependent application limits are
    /// evaluated by the ordered application, never by local admission.
    pub fn validate_binary(&self, bytes: &[u8]) -> Result<usize, WireError> {
        if self.is_canonical() {
            return validate_command(bytes, self.commands);
        }
        if bytes.len() > self.commands.batch_bytes {
            return Err(WireError::SizeLimit);
        }
        binary::visit_points(bytes, |_, key, value| self.accepts_point_fields(key, value))
            .map_err(|_| WireError::InvalidCommand)?;
        let count = usize::from(bytes[0]);
        if count > self.commands.operations {
            return Err(WireError::InvalidCount);
        }
        Ok(count)
    }

    pub(crate) fn accepts_point_fields(&self, key: &[u8], value: Option<&[u8]>) -> bool {
        !self.is_canonical()
            && !key.is_empty()
            && key.len() <= self.commands.key_bytes
            && value.is_none_or(|v| v.len() <= self.commands.value_bytes)
    }

    pub(crate) fn accepts_scalar(&self, count: usize) -> bool {
        !self.is_canonical() && (1..=self.commands.operations).contains(&count)
    }

    /// Exact comparison covers the descriptor/application version, command
    /// format and version, and every deterministic limit.
    pub fn peer_descriptor(&self) -> &[u8] {
        &self.peer_bytes
    }

    pub fn accepts_peer(&self, peer: &[u8]) -> bool {
        peer == self.peer_descriptor()
    }
}

/// Result of an already-decided batch with no local reply recipient.
#[derive(Debug, Eq, PartialEq)]
pub enum NonOriginInstall {
    Empty,
    Replay,
    Applied(BatchId),
}

#[derive(Debug, Eq, PartialEq)]
enum CanonicalBoundaryError {
    PolicyMismatch,
    BodyKind,
    Wire(WireError),
    Install(CanonicalInstallError),
    OriginMismatch,
    Position,
    Encoding,
}

/// One original canonical admission with its immutable body, policy and
/// assigned batch identity. No splitting or merging is permitted here.
pub struct PreparedOrigin {
    admitted: AdmittedCommand,
    policy: Policy,
    batch: BatchId,
}

/// A complete admitted body awaiting the router's single BatchId assignment.
pub(crate) struct UnassignedOrigin {
    admitted: AdmittedCommand,
    policy: Policy,
}

impl UnassignedOrigin {
    pub(crate) fn admit(
        policy: Policy,
        budget: &ReplyBudget,
        body: SharedPayload,
    ) -> Result<Self, ReserveError> {
        Self::admit_with_pool(policy, budget, body, None)
    }

    pub(crate) fn admit_with_pool(
        policy: Policy,
        budget: &ReplyBudget,
        body: SharedPayload,
        pool: Option<&std::sync::Arc<crate::byte_pool::BytePool>>,
    ) -> Result<Self, ReserveError> {
        Ok(Self {
            admitted: budget.try_admit_command_with_pool(policy, body, pool)?,
            policy,
        })
    }

    pub(crate) fn body(&self) -> &SharedPayload {
        self.admitted.command().payload()
    }

    pub(crate) fn empty_reply_group(&self) -> Result<OriginReplies, WireError> {
        self.admitted.empty_reply_group()
    }

    pub(crate) fn bind(self, batch: BatchId) -> PreparedOrigin {
        PreparedOrigin {
            admitted: self.admitted,
            policy: self.policy,
            batch,
        }
    }
}

impl PreparedOrigin {
    pub fn admit(
        policy: Policy,
        budget: &ReplyBudget,
        batch: BatchId,
        body: SharedPayload,
    ) -> Result<Self, ReserveError> {
        Ok(UnassignedOrigin::admit(policy, budget, body)?.bind(batch))
    }

    pub fn body(&self) -> &SharedPayload {
        self.admitted.command().payload()
    }

    pub fn batch(&self) -> BatchId {
        self.batch
    }
}

pub enum OriginInstall {
    Replay,
    Applied {
        batch: BatchId,
        replies: OriginReplies,
    },
}

/// A full installed outcome, never a second executable command. Field
/// order keeps results and their array credited even if the queue is
/// destroyed or encoding fails. The decoded command is retired before
/// handoff: installed results own their backing independently.
pub(crate) struct PendingOriginResults {
    results: Vec<Result<crate::v16_application::Applied, crate::v16_application::Error>>,
    positions: ReservedPositions,
    batch: BatchId,
    slot: Slot,
    apply_ns: Option<u128>,
}

pub(crate) enum DeferredOrigin {
    Replay,
    Applied(PendingOriginResults),
}

impl PendingOriginResults {
    fn try_encode(self) -> Result<OriginInstall, CanonicalBoundaryError> {
        let mut replies =
            OriginReplies::new(&self.positions).map_err(CanonicalBoundaryError::Wire)?;
        let Self {
            results,
            mut positions,
            batch,
            slot,
            apply_ns,
        } = self;
        // The position iterator and reply group independently pin credit
        // until all consumed and unconsumed results have been destroyed.
        let count = results.len();
        let encode_started = apply_ns.map(|_| std::time::Instant::now());
        let mut descriptor_bytes = 0usize;
        if apply_ns.is_some() {
            descriptor_bytes = results.capacity()
                * size_of::<Result<crate::v16_application::Applied, crate::v16_application::Error>>(
                );
            for applied in results.iter().flatten() {
                descriptor_bytes +=
                    applied.changes.capacity() * size_of::<crate::v16_application::Change>();
                let capacity = match &applied.response {
                    crate::v16_application::Response::Range { entries, .. } => entries.capacity(),
                    crate::v16_application::Response::DeleteRange { previous, .. } => {
                        previous.capacity()
                    }
                    crate::v16_application::Response::Put { .. } => 0,
                };
                descriptor_bytes += capacity * size_of::<crate::v16_application::Entry>();
            }
        }
        for (offset, (position, result)) in positions.by_ref().zip(results).enumerate() {
            let position = position
                .bind(batch, offset)
                .map_err(|_| CanonicalBoundaryError::Position)?;
            let positioned = position
                .complete(batch, offset, result)
                .map_err(|_| CanonicalBoundaryError::Position)?;
            let encoded = positioned
                .encode()
                .map_err(|_| CanonicalBoundaryError::Encoding)?;
            replies
                .push(encoded)
                .map_err(CanonicalBoundaryError::Wire)?;
        }
        drop(positions);
        if let (Some(apply_ns), Some(encode_started)) = (apply_ns, encode_started) {
            let encoded: usize = replies.frames().map(<[u8]>::len).sum();
            eprintln!(
                "rabia_canonical_stage route=origin slot={} ops={count} apply_ns={apply_ns} encode_ns={} descriptor_bytes={descriptor_bytes} encoded_bytes={encoded} reserved_bytes={}",
                slot.0,
                encode_started.elapsed().as_nanos(),
                replies.reserved_bytes()
            );
        }
        Ok(OriginInstall::Applied { batch, replies })
    }

    pub(crate) fn encode(self) -> OriginInstall {
        let slot = self.slot;
        match self.try_encode() {
            Ok(outcome) => outcome,
            Err(error) => {
                eprintln!("fatal canonical completion at slot {}: {error:?}", slot.0);
                std::process::exit(70);
            }
        }
    }
}

/// Inactive canonical application boundary. The caller owns the independent
/// ingress-body credit and establishes genuine decision provenance and the
/// exact origin/recipient mapping. Both routes use one authoritative store.
pub struct CanonicalApplication {
    policy: Policy,
    order: Option<CanonicalOrder>,
    value_pool: Option<std::sync::Arc<crate::byte_pool::BytePool>>,
    sample_every: usize,
}

/// Compatibility name for the prior non-origin-only adapter.
pub type CanonicalNonOrigin = CanonicalApplication;

impl CanonicalApplication {
    pub fn new(policy: Policy) -> Option<Self> {
        if !policy.is_canonical() {
            return None;
        }
        let fields = policy.commands();
        Some(Self {
            policy,
            order: Some(CanonicalOrder::new(
                policy.application(),
                fields.key_bytes,
                fields.value_bytes,
                fields.operations,
            )),
            value_pool: None,
            sample_every: 0,
        })
    }

    pub(crate) fn configure_fixture(
        &mut self,
        pool: Option<std::sync::Arc<crate::byte_pool::BytePool>>,
        sample_every: usize,
    ) {
        self.value_pool = pool;
        self.sample_every = sample_every;
    }

    fn sample(&self, slot: Slot) -> Option<std::time::Instant> {
        (self.sample_every != 0 && slot.0.is_multiple_of(self.sample_every as u64))
            .then(std::time::Instant::now)
    }

    pub fn next_slot(&self) -> Slot {
        Slot(self.order.as_ref().expect("canonical owner").next_slot())
    }

    pub fn revision(&self) -> i64 {
        self.order.as_ref().expect("canonical owner").revision()
    }

    /// Post-decision boundary faults are not deterministic application
    /// errors. Terminate the replica process without retry or unwinding.
    /// Ordinary Range/Put/Delete errors are executed and discarded normally.
    pub fn install_decided(
        &mut self,
        slot: Slot,
        batch: Option<BatchId>,
        body: Option<SharedPayload>,
        peer_descriptor: &[u8],
    ) -> NonOriginInstall {
        match self.try_install(slot, batch, body, peer_descriptor) {
            Ok(outcome) => outcome,
            Err(error) => {
                eprintln!(
                    "fatal canonical non-origin install at slot {}: {error:?}",
                    slot.0
                );
                std::process::exit(70);
            }
        }
    }

    /// Consume the original admission only for its exact decided body and
    /// batch identity. Any unexpected post-order fault is process-terminal.
    pub fn install_origin_decided(
        &mut self,
        slot: Slot,
        batch: BatchId,
        body: &SharedPayload,
        peer_descriptor: &[u8],
        prepared: PreparedOrigin,
    ) -> OriginInstall {
        match self.try_install_origin(slot, batch, body, peer_descriptor, prepared) {
            Ok(outcome) => outcome,
            Err(error) => {
                eprintln!(
                    "fatal canonical origin install at slot {}: {error:?}",
                    slot.0
                );
                std::process::exit(70);
            }
        }
    }

    fn try_install_origin(
        &mut self,
        slot: Slot,
        batch: BatchId,
        body: &SharedPayload,
        peer_descriptor: &[u8],
        prepared: PreparedOrigin,
    ) -> Result<OriginInstall, CanonicalBoundaryError> {
        if !self.policy.accepts_peer(peer_descriptor) || self.policy != prepared.policy {
            return Err(CanonicalBoundaryError::PolicyMismatch);
        }
        if batch != prepared.batch || !prepared.body().exact_eq(body) {
            return Err(CanonicalBoundaryError::OriginMismatch);
        }
        let (decoded, mut positions) = prepared.admitted.into_parts();
        let command = decoded.command();
        let count = command.operations().len();
        if positions.len() != count {
            return Err(CanonicalBoundaryError::Position);
        }
        let operations = normalized(command);
        let mut replies = OriginReplies::new(&positions).map_err(CanonicalBoundaryError::Wire)?;
        let started = self.sample(slot);
        let owner = self.order.take().ok_or(CanonicalBoundaryError::Position)?;
        let mut cursor = match owner.begin_origin(slot.0, batch, &operations[..count]) {
            OriginStart::Rejected(owner, error) => {
                self.order = Some(owner);
                return Err(CanonicalBoundaryError::Install(error));
            }
            OriginStart::Replay(owner) => {
                self.order = Some(owner);
                return Ok(OriginInstall::Replay);
            }
            OriginStart::Ready(cursor) => cursor,
            OriginStart::Fault => return Err(CanonicalBoundaryError::Position),
        };
        // The cursor exclusively owns the ordered state. Every result is
        // bound to its original reservation and retired before the next step.
        // An unexpected failure after begin leaves no resumable owner.
        for (offset, position) in positions.by_ref().enumerate() {
            let (actual, result) = cursor
                .next_result()
                .ok_or(CanonicalBoundaryError::Position)?;
            if actual != offset {
                return Err(CanonicalBoundaryError::Position);
            }
            let position = position
                .bind(batch, offset)
                .map_err(|_| CanonicalBoundaryError::Position)?;
            let positioned = position
                .complete(batch, actual, result)
                .map_err(|_| CanonicalBoundaryError::Position)?;
            let encoded = positioned
                .encode()
                .map_err(|_| CanonicalBoundaryError::Encoding)?;
            replies
                .push(encoded)
                .map_err(CanonicalBoundaryError::Wire)?;
        }
        self.order = Some(cursor.finish().ok_or(CanonicalBoundaryError::Position)?);
        drop(positions);
        // No frame is observable by the writer before finish restores the
        // owner and establishes complete ordered execution of the batch.
        if let Some(started) = started {
            eprintln!(
                "rabia_canonical_incremental slot={} ops={count} apply_encode_ns={} encoded_bytes={} reserved_bytes={}",
                slot.0,
                started.elapsed().as_nanos(),
                replies.frames().map(<[u8]>::len).sum::<usize>(),
                replies.reserved_bytes(),
            );
        }
        Ok(OriginInstall::Applied { batch, replies })
    }

    pub(crate) fn install_origin_results(
        &mut self,
        slot: Slot,
        batch: BatchId,
        body: &SharedPayload,
        peer_descriptor: &[u8],
        prepared: PreparedOrigin,
    ) -> DeferredOrigin {
        match self.try_install_origin_results(slot, batch, body, peer_descriptor, prepared) {
            Ok(outcome) => outcome,
            Err(error) => {
                eprintln!(
                    "fatal canonical origin install at slot {}: {error:?}",
                    slot.0
                );
                std::process::exit(70);
            }
        }
    }

    fn try_install_origin_results(
        &mut self,
        slot: Slot,
        batch: BatchId,
        body: &SharedPayload,
        peer_descriptor: &[u8],
        prepared: PreparedOrigin,
    ) -> Result<DeferredOrigin, CanonicalBoundaryError> {
        if !self.policy.accepts_peer(peer_descriptor) || self.policy != prepared.policy {
            return Err(CanonicalBoundaryError::PolicyMismatch);
        }
        // Full byte comparison, not shape/count/digest equality. It also
        // rejects same-shape swaps and changed operands before state mutation.
        if batch != prepared.batch || !prepared.body().exact_eq(body) {
            return Err(CanonicalBoundaryError::OriginMismatch);
        }
        let (decoded, positions) = prepared.admitted.into_parts();
        let command = decoded.command();
        let count = command.operations().len();
        if positions.len() != count {
            return Err(CanonicalBoundaryError::Position);
        }
        let (installed, apply_ns) = {
            let operations = normalized(command);
            let started = self.sample(slot);
            let installed = self
                .order
                .as_mut()
                .ok_or(CanonicalBoundaryError::Position)?
                .install_full(slot.0, batch, &operations[..count])
                .map_err(CanonicalBoundaryError::Install)?;
            (installed, started.map(|t| t.elapsed().as_nanos()))
        };
        // The verified installer returns owned results, not references to
        // decoded operands. Retire the input before transferring work to
        // the encoder. Positions still pin the complete reply reservation.
        drop(decoded);
        match installed {
            Installed::Replay => Ok(DeferredOrigin::Replay),
            Installed::Applied {
                batch: actual,
                results,
            } if actual == batch && results.len() == count && results.capacity() == count => {
                Ok(DeferredOrigin::Applied(PendingOriginResults {
                    results,
                    positions,
                    batch,
                    slot,
                    apply_ns,
                }))
            }
            _ => Err(CanonicalBoundaryError::Position),
        }
    }

    fn try_install(
        &mut self,
        slot: Slot,
        batch: Option<BatchId>,
        body: Option<SharedPayload>,
        peer_descriptor: &[u8],
    ) -> Result<NonOriginInstall, CanonicalBoundaryError> {
        if !self.policy.accepts_peer(peer_descriptor) {
            return Err(CanonicalBoundaryError::PolicyMismatch);
        }
        if batch.is_some() != body.is_some() {
            return Err(CanonicalBoundaryError::BodyKind);
        }
        let outcome = if let Some(body) = body {
            let started = self.sample(slot);
            let command = CommandBatch::decode_with_value_pool(
                body,
                self.policy.commands(),
                self.value_pool.as_ref(),
            )
            .map_err(CanonicalBoundaryError::Wire)?;
            let count = command.operations().len();
            // MAX_BATCH is checked by the shared canonical parser. Borrow
            // keys/values from the immutable decoded command. No heap
            // operation descriptor array or origin reservation is needed.
            let operations = normalized(&command);
            let decoded_ns = started.map(|t| t.elapsed().as_nanos());
            let apply_started = started.map(|_| std::time::Instant::now());
            let result = self
                .order
                .as_mut()
                .ok_or(CanonicalBoundaryError::Position)?
                .install_discard(slot.0, batch, &operations[..count]);
            if let (Some(decoded_ns), Some(apply_started)) = (decoded_ns, apply_started) {
                eprintln!(
                    "rabia_canonical_stage route=nonorigin slot={} ops={count} decode_ns={decoded_ns} apply_ns={} replay={}",
                    slot.0, apply_started.elapsed().as_nanos(), u8::from(matches!(result, Ok(Discarded::Replay)))
                );
            }
            result
        } else {
            self.order
                .as_mut()
                .ok_or(CanonicalBoundaryError::Position)?
                .install_discard(slot.0, None, &[])
        }
        .map_err(CanonicalBoundaryError::Install)?;
        Ok(match outcome {
            Discarded::Empty => NonOriginInstall::Empty,
            Discarded::Replay => NonOriginInstall::Replay,
            Discarded::Applied(id) => NonOriginInstall::Applied(id),
        })
    }
}

fn normalized(command: &CommandBatch) -> [Operation<'_>; MAX_BATCH] {
    let mut operations = std::array::from_fn(|_| Operation::Range {
        span: Span::Exact(b""),
        limit: 0,
        keys_only: false,
        count_only: true,
    });
    for (target, operation) in operations.iter_mut().zip(command.operations()) {
        *target = operation;
    }
    operations
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canonical_policy() -> Policy {
        Policy::new(
            Limits {
                scan_entries: 8,
                delete_entries: 1,
                response_bytes: 4096,
                change_bytes: 4096,
            },
            CommandLimits {
                batch_bytes: 4096,
                operations: MAX_BATCH,
                key_bytes: 4,
                value_bytes: 32,
            },
        )
        .unwrap()
    }

    fn id() -> BatchId {
        BatchId::new(
            crate::PeerId(0),
            crate::kv::RequestId {
                client: 1,
                sequence: 0,
            },
            1,
        )
    }

    #[test]
    fn non_origin_policy_boundary_validates_and_executes_without_reply_credit() {
        let policy = canonical_policy();
        let mut owner = CanonicalNonOrigin::new(policy).unwrap();
        let value = SharedPayload::from_vec(vec![1; 32], 32).unwrap();
        let ops = [
            Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            },
            Operation::Put {
                key: b"b",
                value: &value,
                prev_kv: false,
            },
            // Deterministically fails DeleteLimit; not a local fatal error.
            Operation::DeleteRange {
                span: Span::From(b"a"),
                prev_kv: true,
            },
        ];
        let command = CommandBatch::encode(&ops, policy.commands()).unwrap();
        let body = || Some(command.payload().share());
        assert_eq!(
            owner.try_install(Slot(0), Some(id()), body(), b"wrong"),
            Err(CanonicalBoundaryError::PolicyMismatch)
        );
        assert_eq!(
            owner.try_install(Slot(0), None, body(), policy.peer_descriptor()),
            Err(CanonicalBoundaryError::BodyKind)
        );
        let malformed = SharedPayload::from_vec(vec![0], 1).unwrap();
        assert!(matches!(
            owner.try_install(
                Slot(0),
                Some(id()),
                Some(malformed),
                policy.peer_descriptor()
            ),
            Err(CanonicalBoundaryError::Wire(_))
        ));
        assert!(matches!(
            owner.try_install(Slot(1), Some(id()), body(), policy.peer_descriptor()),
            Err(CanonicalBoundaryError::Install(_))
        ));
        assert_eq!(owner.next_slot(), Slot(0));
        assert_eq!(owner.revision(), 1);
        assert_eq!(
            owner.install_decided(Slot(0), None, None, policy.peer_descriptor()),
            NonOriginInstall::Empty
        );
        assert_eq!(
            owner.install_decided(Slot(1), Some(id()), body(), policy.peer_descriptor()),
            NonOriginInstall::Applied(id())
        );
        assert_eq!(owner.revision(), 3);
        assert_eq!(
            owner.install_decided(Slot(2), Some(id()), body(), policy.peer_descriptor()),
            NonOriginInstall::Replay
        );
        assert_eq!(owner.next_slot(), Slot(3));
        assert_eq!(owner.revision(), 3);
    }

    #[test]
    fn incremental_inline_matches_deferred_frames_and_state() {
        let policy = canonical_policy();
        let budget = ReplyBudget::new(1024 * 1024).unwrap();
        let value = SharedPayload::from_vec(vec![7; 32], 32).unwrap();
        let command = CommandBatch::encode(
            &[
                Operation::Put {
                    key: b"a",
                    value: &value,
                    prev_kv: true,
                },
                Operation::Put {
                    key: b"b",
                    value: &value,
                    prev_kv: false,
                },
                Operation::DeleteRange {
                    span: Span::From(b"a"),
                    prev_kv: true,
                },
                Operation::Range {
                    span: Span::From(b"a"),
                    limit: 1,
                    keys_only: false,
                    count_only: false,
                },
            ],
            policy.commands(),
        )
        .unwrap();
        let prepare =
            || PreparedOrigin::admit(policy, &budget, id(), command.payload().share()).unwrap();
        let mut inline = CanonicalApplication::new(policy).unwrap();
        let mut deferred = CanonicalApplication::new(policy).unwrap();
        let OriginInstall::Applied {
            replies: actual, ..
        } = inline.install_origin_decided(
            Slot(0),
            id(),
            command.payload(),
            policy.peer_descriptor(),
            prepare(),
        )
        else {
            panic!("expected inline results");
        };
        let DeferredOrigin::Applied(work) = deferred.install_origin_results(
            Slot(0),
            id(),
            command.payload(),
            policy.peer_descriptor(),
            prepare(),
        ) else {
            panic!("expected deferred results");
        };
        let OriginInstall::Applied {
            replies: expected, ..
        } = work.encode()
        else {
            panic!("expected encoded deferred results");
        };
        assert_eq!(
            actual.frames().collect::<Vec<_>>(),
            expected.frames().collect::<Vec<_>>()
        );
        assert_eq!(inline.revision(), deferred.revision());
        assert_eq!(inline.next_slot(), deferred.next_slot());
        assert_eq!(actual.frames().len(), 4);
        drop(actual);
        drop(expected);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn origin_rejects_same_shape_swaps_and_pins_encoded_group() {
        let policy = canonical_policy();
        let mut owner = CanonicalApplication::new(policy).unwrap();
        let value = SharedPayload::from_vec(vec![1; 32], 32).unwrap();
        let put = |key| Operation::Put {
            key,
            value: &value,
            prev_kv: true,
        };
        let command = CommandBatch::encode(&[put(b"a"), put(b"b")], policy.commands()).unwrap();
        let swapped = CommandBatch::encode(&[put(b"b"), put(b"a")], policy.commands()).unwrap();
        let total = crate::v16_reply_budget::command_position_charges(policy, &command)
            .unwrap()
            .iter()
            .map(|charge| charge.total_bytes())
            .sum();
        let budget = ReplyBudget::new(total).unwrap();
        let prepare = || PreparedOrigin::admit(policy, &budget, id(), command.payload().share());
        assert!(matches!(
            owner.try_install_origin(
                Slot(0),
                id(),
                swapped.payload(),
                policy.peer_descriptor(),
                prepare().unwrap()
            ),
            Err(CanonicalBoundaryError::OriginMismatch)
        ));
        assert_eq!(owner.next_slot(), Slot(0));
        assert_eq!(owner.revision(), 1);
        let wrong = BatchId::new(
            crate::PeerId(1),
            crate::kv::RequestId {
                client: 1,
                sequence: 0,
            },
            1,
        );
        assert!(matches!(
            owner.try_install_origin(
                Slot(0),
                wrong,
                command.payload(),
                policy.peer_descriptor(),
                prepare().unwrap()
            ),
            Err(CanonicalBoundaryError::OriginMismatch)
        ));
        let OriginInstall::Applied { batch, replies } = owner.install_origin_decided(
            Slot(0),
            id(),
            command.payload(),
            policy.peer_descriptor(),
            prepare().unwrap(),
        ) else {
            panic!("expected origin results");
        };
        assert_eq!(batch, id());
        assert_eq!(owner.revision(), 3);
        assert_eq!(replies.frames().len(), 2);
        for frame in replies.frames() {
            assert_eq!(
                u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize,
                frame.len() - 4
            );
        }
        assert!(matches!(prepare(), Err(ReserveError::Busy)));
        drop(replies);
        // Local replay never emits a second result; group credit is returned.
        assert!(matches!(
            owner.install_origin_decided(
                Slot(1),
                id(),
                command.payload(),
                policy.peer_descriptor(),
                prepare().unwrap()
            ),
            OriginInstall::Replay
        ));
        assert!(prepare().is_ok());
        assert_eq!(owner.revision(), 3);
        // Non-origin installs advance the very same global cursor.
        assert_eq!(
            owner.install_decided(Slot(2), None, None, policy.peer_descriptor()),
            NonOriginInstall::Empty
        );
        assert_eq!(owner.next_slot(), Slot(3));
    }

    #[test]
    fn installed_heap_value_outlives_reply_credit_and_delete_releases_backing() {
        let policy = canonical_policy();
        let pool = crate::byte_pool::BytePool::new(crate::byte_pool::BODY_OVERHEAD + 32);
        let budget = ReplyBudget::new(1024 * 1024).unwrap();
        let mut owner = CanonicalApplication::new(policy).unwrap();
        owner.configure_fixture(Some(pool.clone()), 0);
        let value = SharedPayload::from_vec(vec![1; 32], 32).unwrap();
        let command = CommandBatch::encode(
            &[Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            }],
            policy.commands(),
        )
        .unwrap();
        let prepare = || {
            UnassignedOrigin::admit_with_pool(
                policy,
                &budget,
                command.payload().share(),
                Some(&pool),
            )
        };
        let prepared = prepare().unwrap().bind(id());
        let OriginInstall::Applied { replies, .. } = owner.install_origin_decided(
            Slot(0),
            id(),
            command.payload(),
            policy.peer_descriptor(),
            prepared,
        ) else {
            panic!("expected origin Put");
        };
        assert!(budget.used_bytes() > 0);
        drop(replies);
        assert_eq!(budget.used_bytes(), 0);
        assert!(pool.reserve(32).is_none());
        assert!(matches!(prepare(), Err(ReserveError::Allocation)));
        assert_eq!(budget.used_bytes(), 0);
        let second = BatchId::new(
            crate::PeerId(1),
            crate::kv::RequestId {
                client: 1,
                sequence: 0,
            },
            1,
        );
        assert!(matches!(
            owner.try_install(
                Slot(1),
                Some(second),
                Some(command.payload().share()),
                policy.peer_descriptor()
            ),
            Err(CanonicalBoundaryError::Wire(WireError::Allocation))
        ));
        assert_eq!(owner.next_slot(), Slot(1));
        assert_eq!(owner.revision(), 2);
        let delete = CommandBatch::encode(
            &[Operation::DeleteRange {
                span: Span::Exact(b"a"),
                prev_kv: true,
            }],
            policy.commands(),
        )
        .unwrap();
        assert_eq!(
            owner.install_decided(
                Slot(1),
                Some(second),
                Some(delete.payload().share()),
                policy.peer_descriptor(),
            ),
            NonOriginInstall::Applied(second)
        );
        assert!(pool.reserve(32).is_some());
        assert_eq!(pool.charged(), 0);
        assert_eq!(owner.revision(), 3);
    }

    #[test]
    fn deferred_rejected_put_retires_decoded_backing_before_completion() {
        let baseline = canonical_policy();
        let policy = Policy::new(
            Limits {
                change_bytes: 0,
                ..baseline.application()
            },
            baseline.commands(),
        )
        .unwrap();
        let pool = crate::byte_pool::BytePool::new_unique(crate::byte_pool::BODY_OVERHEAD + 32);
        let budget = ReplyBudget::new(1024 * 1024).unwrap();
        let mut owner = CanonicalApplication::new(policy).unwrap();
        owner.configure_fixture(Some(pool.clone()), 0);
        let value = SharedPayload::from_vec(vec![42; 32], 32).unwrap();
        let command = CommandBatch::encode(
            &[Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            }],
            policy.commands(),
        )
        .unwrap();
        let prepared = UnassignedOrigin::admit_with_pool(
            policy,
            &budget,
            command.payload().share(),
            Some(&pool),
        )
        .unwrap()
        .bind(id());
        let charge = budget.used_bytes();
        assert!(charge > 0);
        assert!(pool.reserve(32).is_none());
        let DeferredOrigin::Applied(work) = owner.install_origin_results(
            Slot(0),
            id(),
            command.payload(),
            policy.peer_descriptor(),
            prepared,
        ) else {
            panic!("expected deferred error");
        };
        assert_eq!(owner.next_slot(), Slot(1));
        assert_eq!(owner.revision(), 1);
        assert_eq!(
            work.results.as_slice(),
            &[Err(crate::v16_application::Error::ChangeLimit)]
        );
        // The rejected Put has no state or result owner. Its decoded
        // backing can be collected before the encoder consumes the work.
        assert!(pool.reserve(32).is_some());
        assert_eq!(pool.charged(), 0);
        assert_eq!(budget.used_bytes(), charge);
        let mut expected = [0; 512];
        let length = crate::v16_wire::encode_reply(
            &Err(crate::v16_application::Error::ChangeLimit),
            &mut expected,
        )
        .unwrap();
        let OriginInstall::Applied { replies, .. } = work.encode() else {
            panic!("expected encoded error");
        };
        assert_eq!(replies.frames().next().unwrap(), &expected[..length]);
        assert_eq!(budget.used_bytes(), charge);
        drop(replies);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn deferred_origin_retains_old_value_after_later_delete() {
        let policy = canonical_policy();
        let pool = crate::byte_pool::BytePool::new_unique(crate::byte_pool::BODY_OVERHEAD + 32);
        let budget = ReplyBudget::new(1024 * 1024).unwrap();
        let mut owner = CanonicalApplication::new(policy).unwrap();
        owner.configure_fixture(Some(pool.clone()), 0);
        let value = SharedPayload::from_vec(vec![42; 32], 32).unwrap();
        let put = CommandBatch::encode(
            &[Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            }],
            policy.commands(),
        )
        .unwrap();
        let read = CommandBatch::encode(
            &[Operation::Range {
                span: Span::Exact(b"a"),
                limit: 0,
                keys_only: false,
                count_only: false,
            }],
            policy.commands(),
        )
        .unwrap();
        let delete = CommandBatch::encode(
            &[Operation::DeleteRange {
                span: Span::Exact(b"a"),
                prev_kv: false,
            }],
            policy.commands(),
        )
        .unwrap();
        let batch = |sequence| {
            BatchId::new(
                crate::PeerId(0),
                crate::kv::RequestId {
                    client: 1,
                    sequence: 0,
                },
                sequence,
            )
        };
        let prepare = |command: &CommandBatch, sequence| {
            UnassignedOrigin::admit_with_pool(
                policy,
                &budget,
                command.payload().share(),
                Some(&pool),
            )
            .unwrap()
            .bind(batch(sequence))
        };
        drop(owner.install_origin_decided(
            Slot(0),
            batch(0),
            put.payload(),
            policy.peer_descriptor(),
            prepare(&put, 0),
        ));
        let DeferredOrigin::Applied(work) = owner.install_origin_results(
            Slot(1),
            batch(1),
            read.payload(),
            policy.peer_descriptor(),
            prepare(&read, 1),
        ) else {
            panic!("expected deferred read");
        };
        let mut expected = [0; 512];
        let length = crate::v16_wire::encode_reply(&work.results[0], &mut expected).unwrap();
        assert!(budget.used_bytes() > 0);
        assert_eq!(
            owner.install_decided(
                Slot(2),
                Some(batch(2)),
                Some(delete.payload().share()),
                policy.peer_descriptor(),
            ),
            NonOriginInstall::Applied(batch(2))
        );
        assert_eq!(owner.revision(), 3);
        assert!(pool.reserve(32).is_none());
        let OriginInstall::Applied { replies, .. } = work.encode() else {
            panic!("expected encoded read");
        };
        assert_eq!(replies.frames().next().unwrap(), &expected[..length]);
        // Encoded bytes are independent of the original value allocation.
        assert!(pool.reserve(32).is_some());
        assert!(budget.used_bytes() > 0);
        drop(replies);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn non_origin_fatal_boundary_exits_process() {
        const CHILD: &str = "RABIA_CANONICAL_FATAL_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let mut owner = CanonicalNonOrigin::new(canonical_policy()).unwrap();
            owner.install_decided(Slot(0), None, None, b"wrong");
            panic!("fatal boundary returned");
        }
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "v16_policy::tests::non_origin_fatal_boundary_exits_process",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(70));
        assert!(String::from_utf8_lossy(&result.stderr).contains("PolicyMismatch"));
    }

    #[test]
    fn policy_pins_deterministic_limits_without_defaults() {
        let application = Limits {
            scan_entries: 16,
            delete_entries: 8,
            response_bytes: 4096,
            change_bytes: 8192,
        };
        let commands = CommandLimits {
            batch_bytes: 4096,
            operations: 8,
            key_bytes: 1024,
            value_bytes: 2048,
        };
        let policy = Policy::new(application, commands).unwrap();
        assert_eq!(policy.application(), application);
        assert_eq!(policy.commands(), commands);
        assert!(
            policy.accepts_peer(
                Policy::new(application, commands)
                    .unwrap()
                    .peer_descriptor()
            )
        );
        let other = Policy::new(
            Limits {
                change_bytes: application.change_bytes - 1,
                ..application
            },
            commands,
        )
        .unwrap();
        assert!(!policy.accepts_peer(other.peer_descriptor()));
        for offset in 0..POLICY_BYTES {
            let mut changed = policy.peer_bytes;
            changed[offset] ^= 1;
            assert!(!policy.accepts_peer(&changed));
        }
        assert!(!policy.accepts_peer(&policy.peer_descriptor()[..POLICY_BYTES - 1]));
        assert!(
            Policy::new(
                application,
                CommandLimits {
                    operations: MAX_BATCH + 1,
                    ..commands
                }
            )
            .is_none()
        );
        assert!(
            Policy::new(
                application,
                CommandLimits {
                    batch_bytes: binary::MAX_BATCH_BYTES + 1,
                    ..commands
                }
            )
            .is_none()
        );
    }
}
