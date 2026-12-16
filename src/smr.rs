//! Single-owner, sans-I/O, one-active-slot SMR prototype.
//! This module is tested but NOT yet mechanically refined to the V2 theorem.
//! Peer messages must have authentic origin; process restart is forbidden.
use crate::batch::{self, BatchId, BatchLedger, DecodedBatch};
use crate::decided_log::DecidedLog;
use crate::request::{Request, RequestId, Response};
use crate::sender_row::{Record, SenderRow};
use crate::sparse_decisions::{Learn, SparseDecisions};
use crate::{
    Command, Config, Effect as CoreEffect, Envelope, MAX_BATCH, Message, PeerId, Phase, Replica,
    Slot, Status, Value,
};
use crate::{payload::fits_bytes, wire};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerMessage {
    Request(Command),
    BatchAck(BatchId),
    BatchReady(BatchId),
    BatchFetch(BatchId),
    Consensus { slot: Slot, message: Message },
    Decision { slot: Slot, value: Value },
    CatchUp { from: Slot },
}
#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
pub enum Event {
    Client(Request),
    ClientBatch(Vec<Request>),
    Peer(PeerId, PeerMessage),
    Tick,
    Wake,
    Admit(Command),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    Send(PeerId, PeerMessage),
    Broadcast(PeerMessage),
    Reply(RequestId, Response),
}
#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum OrderEffect {
    Send(PeerId, PeerMessage),
    Broadcast(PeerMessage),
    Apply(Slot, Value, DecodedBatch),
    Lookup(Request),
    ProposalSample {
        slot: Slot,
        batch: BatchId,
        pending: usize,
        staged: usize,
        idle: bool,
    },
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Core(crate::Error),
    InvalidPeer,
    InvalidCommand,
    ConflictingOrder,
    ConflictingDecision,
    Capacity,
    Exhausted,
    Failed,
}
impl From<crate::Error> for Error {
    fn from(e: crate::Error) -> Self {
        Self::Core(e)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_log: usize,
    pub max_pending: usize,
    pub max_deferred: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_log: 1_000_000,
            max_pending: 65_536,
            max_deferred: 65_536,
        }
    }
}

struct PendingBatch {
    command: Command,
    decoded: DecodedBatch,
}

struct KnownBatch {
    command: Command,
    installed: bool,
}

// Optional diagnostics owned by the lane, never part of consensus decisions.
#[derive(Default)]
struct IdentityProfile {
    every: usize,
    remaining: usize,
    validations: u64,
    validation_samples: u64,
    validation_ns: u64,
    lookups: u64,
    lookup_samples: u64,
    lookup_ns: u64,
    matches: u64,
    conflicts: u64,
    bind_calls: u64,
    bind_remaining: usize,
    bind_samples: u64,
    bind_ns: u64,
    insertions: u64,
    reuses: u64,
    capacity_failures: u64,
    installed: u64,
    uninstalled_body_bytes: u64,
    peak_uninstalled: u64,
}

impl IdentityProfile {
    fn sample(&mut self) -> Option<Instant> {
        if self.remaining != 0 {
            self.remaining -= 1;
            None
        } else {
            self.remaining = self.every - 1;
            Some(Instant::now())
        }
    }
}

fn body_bytes(command: &Command) -> u64 {
    command
        .tail
        .binary()
        .map_or(0, |body| body.capacity() as u64)
}

#[derive(Default)]
struct StagedBatch {
    decoded: Option<DecodedBatch>,
    // Only the origin collects distinct remote ACKs. Its own stored copy
    // counts once. Other replicas learn readiness from an authenticated peer.
    acknowledgments: Option<SenderRow<()>>,
    ready: bool,
    next_fetch: Option<PeerId>,
    origin_started: Option<Instant>,
}

#[derive(Default)]
struct Spreader {
    staged: BTreeMap<BatchId, StagedBatch>,
    staged_cursor: RetryCursor,
    ready_cursor: RetryCursor,
}

struct IdleWait {
    started: Instant,
    deadline: Instant,
}

#[derive(Default)]
struct RetryCursor {
    after: Option<BatchId>,
    through: Option<BatchId>,
}

const RETRY_BATCHES_PER_TICK: usize = 32;
// Speculative traffic cannot consume the whole retained peer pool on one lane.
const FUTURE_CONSENSUS_LIMIT: usize = 256;
pub(crate) const DEFAULT_RECOVERY_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn sample_slot(global: u64) -> bool {
    // Spread the sample across lanes even when the lane count is a power of two.
    global.wrapping_mul(0x9e3779b97f4a7c15) >> 56 == 0
}

fn retry_page<T>(entries: &BTreeMap<BatchId, T>, cursor: &mut RetryCursor) -> Vec<BatchId> {
    // Fix the end of a pass so new higher keys cannot postpone wraparound.
    let Some(through) = cursor
        .through
        .or_else(|| entries.last_key_value().map(|(&key, _)| key))
    else {
        return Vec::new();
    };
    let mut range = entries.range((cursor.after.map_or(Unbounded, Excluded), Included(through)));
    let keys: Vec<_> = range
        .by_ref()
        .take(RETRY_BATCHES_PER_TICK)
        .map(|(&key, _)| key)
        .collect();
    if range.next().is_none() {
        *cursor = RetryCursor::default();
    } else {
        cursor.through = Some(through);
        cursor.after = keys.last().copied();
    }
    keys
}

/// The ordering owner has no KV state or application response cache.
pub(crate) struct Orderer {
    config: Config,
    id: PeerId,
    seed: u64,
    limits: Limits,
    proxy_seq: u64,
    pending: BTreeMap<BatchId, PendingBatch>,
    spreader: Option<Spreader>,
    trace_proposals: bool,
    known: BTreeMap<BatchId, KnownBatch>,
    policy: Option<crate::v16_policy::Policy>,
    identity_profile: Option<Box<IdentityProfile>>,
    log: DecidedLog,
    // The standalone Engine retains the logical-request contract.
    ordered: Option<BTreeSet<RequestId>>,
    batch_size: usize,
    stats: Stats,
    active: Option<Replica>,
    sent: Vec<Message>,
    deferred: Vec<(PeerId, Slot, Message)>,
    future_consensus: BTreeMap<u64, Vec<(PeerId, Message)>>,
    future_consensus_len: usize,
    future_consensus_bytes: usize,
    future_byte_limit: usize,
    catchup_byte_limit: usize,
    future: SparseDecisions,
    recovery_peer: u16,
    failed: bool,
    lane: u16,
    lanes: u16,
    ceiling: u64,
    demand: u64,
    idle_proposals: bool,
    idle_grace: Duration,
    // A wait belongs to next_slot(). Starting or installing that slot clears it.
    idle_wait: Option<IdleWait>,
}

/// Cumulative per-replica counters. Local decisions exclude learned slots.
/// Do not sum installed slots or batch occupancy across replicas.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    pub installed: u64,
    pub nonempty: u64,
    pub empty: u64,
    pub batch_entries: u64,
    pub new_requests: u64,
    pub local_decisions: u64,
    pub local_fast: u64,
    pub local_slow: u64,
    pub local_phases: u64,
    pub coin_requests: u64,
    pub learned: u64,
    pub future_buffered: u64,
    pub future_consensus_buffered: u64,
    pub future_consensus_bytes: u64,
    pub future_consensus_received: u64,
    pub future_consensus_retained: u64,
    pub future_consensus_duplicates: u64,
    pub future_consensus_dropped: u64,
    pub future_consensus_count_drops: u64,
    pub future_consensus_byte_drops: u64,
    pub future_consensus_slot_drops: u64,
    pub future_consensus_replayed: u64,
    pub future_consensus_superseded: u64,
    pub pending_batches: u64,
    pub catchup_requests: u64,
    pub catchup_decisions: u64,
    pub catchup_pages: u64,
    pub catchup_bytes: u64,
    pub idle: u64,
    pub batch_decodes: u64,
    pub batch_decode_reuses: u64,
    pub decision_decode_skips: u64,
    pub pending_batches_examined: u64,
    pub staged_batches: u64,
    pub spreader_acks: u64,
    pub spreader_released: u64,
    pub spreader_fetches: u64,
    pub spreader_ready_ns: u64,
    pub idle_grace_started: u64,
    pub idle_grace_ready: u64,
    pub idle_grace_early_ready: u64,
    pub idle_grace_expired: u64,
    pub idle_grace_learned: u64,
    pub idle_grace_wait_ns: u64,
    pub idle_grace_overrun_ns: u64,
}
impl Orderer {
    pub fn set_batch_size(&mut self, size: usize) -> Result<(), Error> {
        if !(1..=MAX_BATCH).contains(&size) || !self.log.is_empty() || self.active.is_some() {
            return Err(Error::InvalidCommand);
        }
        self.batch_size = size;
        Ok(())
    }
    pub(crate) fn configure_lane(&mut self, lane: u16, lanes: u16) {
        assert!(lanes > 0 && lane < lanes && self.log.is_empty());
        self.lane = lane;
        self.lanes = lanes;
        // A common, lane-specific deterministic coin domain.
        self.seed ^= (lane as u64).wrapping_mul(0x9e3779b97f4a7c15);
    }
    /// Configure once before any stateless lane traffic. The existing
    /// registry also serves as the immutable command binding registry.
    pub(crate) fn configure_policy(&mut self, policy: crate::v16_policy::Policy) {
        assert!(
            self.ordered.is_none()
                && self.policy.is_none()
                && self.known.is_empty()
                && self.log.is_empty()
                && self.active.is_none()
                && self.future_consensus.is_empty()
                && self.future.len() == 0
        );
        self.policy = Some(policy);
    }

    pub(crate) fn configure_identity_profile(&mut self, every: usize) {
        assert!(self.known.is_empty());
        self.identity_profile = (every != 0).then(|| {
            Box::new(IdentityProfile {
                every,
                ..IdentityProfile::default()
            })
        });
    }

    pub(crate) fn report_identity_profile(&self, lane: u16, terminal: bool) {
        if let Some(p) = &self.identity_profile {
            let unix_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            eprintln!(
                "rabia_v16_identity lane={lane} unix_ns={unix_ns} terminal={} known={} installed={} uninstalled={} peak_uninstalled={} uninstalled_body_bytes={} validations={} validation_samples={} validation_ns={} lookups={} lookup_samples={} lookup_ns={} matches={} conflicts={} bind_calls={} bind_samples={} bind_ns={} insertions={} reuses={} capacity_failures={}",
                u8::from(terminal),
                self.known.len(),
                p.installed,
                self.known.len() as u64 - p.installed,
                p.peak_uninstalled,
                p.uninstalled_body_bytes,
                p.validations,
                p.validation_samples,
                p.validation_ns,
                p.lookups,
                p.lookup_samples,
                p.lookup_ns,
                p.matches,
                p.conflicts,
                p.bind_calls,
                p.bind_samples,
                p.bind_ns,
                p.insertions,
                p.reuses,
                p.capacity_failures
            );
        }
    }

    pub(crate) fn configure_recovery_bytes(&mut self, future: usize, catchup: usize) {
        assert!(self.log.is_empty() && self.future_consensus.is_empty());
        assert!(future >= wire::MAX_FRAME + wire::PEER_PREFIX);
        assert!(catchup >= wire::MAX_DECISION_FRAME);
        self.future_byte_limit = future;
        self.catchup_byte_limit = catchup;
    }
    pub(crate) fn set_window(&mut self, ceiling: u64, demand: u64) {
        self.ceiling = ceiling;
        self.demand = demand;
    }
    pub(crate) fn configure_spreader(&mut self, enabled: bool, trace_proposals: bool) {
        assert!(self.ordered.is_none() && self.log.is_empty() && self.pending.is_empty());
        self.spreader = enabled.then(Spreader::default);
        self.trace_proposals = trace_proposals;
    }
    pub(crate) fn configure_idle_grace(&mut self, grace: Duration) {
        assert!(self.log.is_empty() && self.active.is_none() && self.idle_wait.is_none());
        self.idle_grace = grace;
    }

    pub(crate) fn configure_idle_proposals(&mut self, enabled: bool) {
        assert!(self.log.is_empty() && self.active.is_none() && self.idle_wait.is_none());
        self.idle_proposals = enabled;
    }

    pub(crate) fn idle_deadline(&self) -> Option<Instant> {
        self.idle_wait.as_ref().map(|wait| wait.deadline)
    }

    fn record_idle_wait(&mut self, wait: IdleWait, now: Instant) {
        let nanos = |since| {
            u64::try_from(now.saturating_duration_since(since).as_nanos()).unwrap_or(u64::MAX)
        };
        self.stats.idle_grace_wait_ns = self
            .stats
            .idle_grace_wait_ns
            .saturating_add(nanos(wait.started));
        self.stats.idle_grace_overrun_ns = self
            .stats
            .idle_grace_overrun_ns
            .saturating_add(nanos(wait.deadline));
    }
    fn idle(&self, c: &Command) -> bool {
        self.lanes > 1 && c.proxy == u16::MAX && crate::pipeline::is_idle(c, self.lane)
    }
    pub fn stats(&self) -> Stats {
        Stats {
            future_buffered: self.future.len() as u64,
            future_consensus_buffered: self.future_consensus_len as u64,
            future_consensus_bytes: self.future_consensus_bytes as u64,
            pending_batches: self.pending.len() as u64,
            staged_batches: self.spreader.as_ref().map_or(0, |s| s.staged.len() as u64),
            ..self.stats
        }
    }

    pub fn new(config: Config, id: PeerId, seed: u64, limits: Limits) -> Result<Self, Error> {
        if id.0 >= config.replicas() {
            return Err(Error::InvalidPeer);
        }
        if limits.max_log == 0 || limits.max_pending == 0 || limits.max_deferred == 0 {
            return Err(Error::Capacity);
        }
        Ok(Self {
            config,
            id,
            seed,
            limits,
            proxy_seq: 0,
            pending: BTreeMap::new(),
            spreader: None,
            trace_proposals: false,
            known: BTreeMap::new(),
            policy: None,
            identity_profile: None,
            log: DecidedLog::new(),
            ordered: Some(BTreeSet::new()),
            batch_size: 1,
            stats: Stats::default(),
            active: None,
            sent: Vec::new(),
            deferred: Vec::new(),
            future_consensus: BTreeMap::new(),
            future_consensus_len: 0,
            future_consensus_bytes: 0,
            future_byte_limit: DEFAULT_RECOVERY_BYTES,
            catchup_byte_limit: DEFAULT_RECOVERY_BYTES,
            future: SparseDecisions::new(limits.max_log as u64),
            recovery_peer: (id.0 + 1) % config.replicas(),
            failed: false,
            lane: 0,
            lanes: 1,
            ceiling: u64::MAX,
            demand: 0,
            idle_proposals: true,
            idle_grace: Duration::ZERO,
            idle_wait: None,
        })
    }
    pub fn log(&self) -> &[Value] {
        self.log.as_slice()
    }
    pub fn next_slot(&self) -> Slot {
        Slot(self.log.len() as u64)
    }
    pub fn failed(&self) -> bool {
        self.failed
    }

    /// Errors fail closed: do not dispatch partial output or restart this ID.
    pub fn step(&mut self, event: Event) -> Result<Vec<OrderEffect>, Error> {
        self.step_with_clock(event, Instant::now)
    }

    fn step_with_clock(
        &mut self,
        event: Event,
        clock: impl Fn() -> Instant,
    ) -> Result<Vec<OrderEffect>, Error> {
        if self.failed {
            return Err(Error::Failed);
        }
        let mut out = Vec::new();
        if let Err(e) = self
            .handle(event, &mut out, &clock)
            .and_then(|_| self.pump(&mut out, &clock))
        {
            self.failed = true;
            return Err(e);
        }
        Ok(out)
    }
    pub(crate) fn new_stateless(
        config: Config,
        id: PeerId,
        seed: u64,
        limits: Limits,
    ) -> Result<Self, Error> {
        let mut orderer = Self::new(config, id, seed, limits)?;
        orderer.ordered = None;
        Ok(orderer)
    }

    fn batch_key(&self, c: &Command) -> BatchId {
        let mut key = BatchId::of(c);
        if self.ordered.is_some() {
            key.incarnation = RequestId {
                client: 0,
                sequence: 0,
            };
        }
        key
    }

    fn validate(&mut self, c: &Command) -> Result<DecodedBatch, Error> {
        let started = self.identity_profile.as_mut().and_then(|p| {
            p.validations += 1;
            p.sample()
        });
        let result = self.validate_inner(c, started.is_some());
        if let (Some(p), Some(started)) = (&mut self.identity_profile, started) {
            p.validation_samples += 1;
            p.validation_ns += started.elapsed().as_nanos() as u64;
        }
        result
    }

    fn validate_inner(&mut self, c: &Command, sampled: bool) -> Result<DecodedBatch, Error> {
        if self.idle(c) {
            return Ok(DecodedBatch::default());
        }
        if c.proxy >= self.config.replicas()
            || crate::pipeline::partition(c.proxy_sequence, c.proxy, self.lanes) != self.lane
        {
            return Err(Error::InvalidCommand);
        }
        let key = self.batch_key(c);
        // State/vote and learned future decisions must agree with the first
        // validated full command for their ID, before any cached decode.
        if self.policy.is_some() {
            let lookup_start = sampled.then(Instant::now);
            let known = self.known.get(&key);
            let conflict = known.is_some_and(|known| &known.command != c);
            if let Some(p) = &mut self.identity_profile {
                if let Some(start) = lookup_start {
                    p.lookup_samples += 1;
                    p.lookup_ns += start.elapsed().as_nanos() as u64;
                }
                p.lookups += 1;
                p.matches += u64::from(known.is_some() && !conflict);
                p.conflicts += u64::from(conflict);
            }
            if conflict {
                return Err(Error::ConflictingOrder);
            }
        }
        if let Some(pending) = self.pending.get(&key)
            && &pending.command == c
        {
            self.stats.batch_decode_reuses = self.stats.batch_decode_reuses.saturating_add(1);
            return Ok(pending.decoded.clone());
        }
        if let Some(decoded) = self
            .spreader
            .as_ref()
            .and_then(|s| s.staged.get(&key))
            .and_then(|entry| entry.decoded.as_ref())
            && self
                .known
                .get(&key)
                .is_some_and(|known| &known.command == c)
        {
            self.stats.batch_decode_reuses = self.stats.batch_decode_reuses.saturating_add(1);
            return Ok(decoded.clone());
        }
        self.stats.batch_decodes = self.stats.batch_decodes.saturating_add(1);
        let decoded = match self.policy {
            Some(policy) => DecodedBatch::decode_with_policy(c, Some(policy)),
            None => DecodedBatch::decode(c),
        }
        .ok_or(Error::InvalidCommand)?;
        if self.ordered.is_some()
            && matches!(decoded, DecodedBatch::Binary(_) | DecodedBatch::V16(_))
            || self.ordered.is_none() && decoded.as_slice().iter().any(|r| r.id != key.incarnation)
        {
            return Err(Error::InvalidCommand);
        }
        if self.policy.is_some() {
            // Binding alone confers no pending/staged eligibility. A future
            // consensus message reaches here only after retention checks.
            self.remember_identity(key, c.clone())?;
        }
        Ok(decoded)
    }
    fn decode_value(&mut self, value: &Value) -> Result<DecodedBatch, Error> {
        match value {
            Value::Empty => Ok(DecodedBatch::default()),
            Value::Command(c) => self.validate(c),
        }
    }
    fn remember(&mut self, c: Command) -> Result<(), Error> {
        let decoded = self.validate(&c)?;
        self.remember_validated(c, decoded)
    }
    fn remember_identity(&mut self, key: BatchId, c: Command) -> Result<bool, Error> {
        let started = self.identity_profile.as_mut().and_then(|p| {
            p.bind_calls += 1;
            // Separate countdown: no division on the binding hot path.
            if p.bind_remaining != 0 {
                p.bind_remaining -= 1;
                None
            } else {
                p.bind_remaining = p.every - 1;
                Some(Instant::now())
            }
        });
        let result = self.remember_identity_inner(key, c);
        if let (Some(p), Some(started)) = (&mut self.identity_profile, started) {
            p.bind_samples += 1;
            p.bind_ns += started.elapsed().as_nanos() as u64;
        }
        result
    }

    fn remember_identity_inner(&mut self, key: BatchId, c: Command) -> Result<bool, Error> {
        let cap = self.limits.max_log.saturating_add(self.limits.max_pending);
        let at_capacity = self.known.len() >= cap;
        let known = match self.known.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => {
                if entry.get().command != c {
                    if let Some(p) = &mut self.identity_profile {
                        p.conflicts += 1;
                    }
                    return Err(Error::ConflictingOrder);
                }
                if let Some(p) = &mut self.identity_profile {
                    p.reuses += 1;
                }
                entry.into_mut()
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                if at_capacity {
                    if let Some(p) = &mut self.identity_profile {
                        p.capacity_failures += 1;
                    }
                    return Err(Error::Capacity);
                }
                if let Some(p) = &mut self.identity_profile {
                    p.insertions += 1;
                    p.uninstalled_body_bytes += body_bytes(&c);
                    p.peak_uninstalled = p.peak_uninstalled.max(p.insertions - p.installed);
                }
                entry.insert(KnownBatch {
                    command: c,
                    installed: false,
                })
            }
        };
        Ok(known.installed)
    }

    fn remember_validated(&mut self, c: Command, decoded: DecodedBatch) -> Result<(), Error> {
        if decoded.is_empty() {
            return Ok(());
        }
        let key = self.batch_key(&c);
        let installed = self.remember_identity(key, c.clone())?;
        let needed = match &self.ordered {
            Some(ordered) => decoded.as_slice().iter().any(|r| !ordered.contains(&r.id)),
            None => !installed && self.spreader.is_none(),
        };
        if !self.pending.contains_key(&key) && needed {
            if self.pending.len() >= self.limits.max_pending {
                return Err(Error::Capacity);
            }
            self.pending.insert(
                key,
                PendingBatch {
                    command: c,
                    decoded,
                },
            );
        }
        Ok(())
    }

    fn staged_entry(&mut self, key: BatchId) -> Result<&mut StagedBatch, Error> {
        let spreader = self.spreader.as_mut().ok_or(Error::InvalidCommand)?;
        let full = self.pending.len() + spreader.staged.len() >= self.limits.max_pending;
        match spreader.staged.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::btree_map::Entry::Vacant(entry) if !full => {
                Ok(entry.insert(StagedBatch::default()))
            }
            _ => Err(Error::Capacity),
        }
    }

    fn stage_payload(&mut self, command: Command, from_proposal: bool) -> Result<(), Error> {
        let decoded = self.validate(&command)?;
        if decoded.is_empty() {
            return if from_proposal {
                Ok(())
            } else {
                Err(Error::InvalidCommand)
            };
        }
        let key = BatchId::of(&command);
        if self.remember_identity(key, command)? || self.pending.contains_key(&key) {
            return Ok(());
        }
        let entry = self.staged_entry(key)?;
        entry.decoded = Some(decoded);
        // In the gated mode a genuine proposal already passed the readiness
        // check at its sender. This repairs a dropped READY together with data.
        entry.ready |= from_proposal;
        self.promote_ready(key);
        Ok(())
    }

    fn promote_ready(&mut self, key: BatchId) {
        let staged = &mut self.spreader.as_mut().unwrap().staged;
        if staged
            .get(&key)
            .is_some_and(|e| e.ready && e.decoded.is_some())
        {
            let decoded = staged.remove(&key).unwrap().decoded.unwrap();
            self.pending.insert(
                key,
                PendingBatch {
                    command: self.known[&key].command.clone(),
                    decoded,
                },
            );
        }
    }

    fn accept_ack(&mut self, key: BatchId, sender: Option<PeerId>, out: &mut Vec<OrderEffect>) {
        let staged = &mut self.spreader.as_mut().unwrap().staged;
        if let Some(entry) = staged.get_mut(&key)
            && !entry.ready
            && let Some(acks) = &mut entry.acknowledgments
        {
            if let Some(sender) = sender
                && matches!(acks.record(usize::from(sender.0), ()), Record::Inserted)
            {
                self.stats.spreader_acks = self.stats.spreader_acks.saturating_add(1);
            }
            if acks.ready() {
                entry.ready = true;
                self.stats.spreader_released = self.stats.spreader_released.saturating_add(1);
                if let Some(started) = entry.origin_started {
                    let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    self.stats.spreader_ready_ns =
                        self.stats.spreader_ready_ns.saturating_add(elapsed);
                }
                out.push(OrderEffect::Broadcast(PeerMessage::BatchReady(key)));
                self.promote_ready(key);
            }
        }
    }

    fn ask_batch(&mut self, key: BatchId, peer: PeerId, out: &mut Vec<OrderEffect>) {
        let mut next = (peer.0 + 1) % self.config.replicas();
        if next == self.id.0 {
            next = (next + 1) % self.config.replicas();
        }
        self.spreader
            .as_mut()
            .unwrap()
            .staged
            .get_mut(&key)
            .unwrap()
            .next_fetch = Some(PeerId(next));
        self.stats.spreader_fetches = self.stats.spreader_fetches.saturating_add(1);
        out.push(OrderEffect::Send(peer, PeerMessage::BatchFetch(key)));
    }

    fn accept_ready(
        &mut self,
        key: BatchId,
        sender: PeerId,
        out: &mut Vec<OrderEffect>,
    ) -> Result<(), Error> {
        if self.known.get(&key).is_some_and(|known| known.installed)
            || self.pending.contains_key(&key)
        {
            return Ok(());
        }
        let staged = self.staged_entry(key)?;
        let fetch = !staged.ready && staged.decoded.is_none();
        staged.ready = true;
        if fetch {
            self.ask_batch(key, sender, out);
        }
        self.promote_ready(key);
        Ok(())
    }

    fn check_spreader_key(&self, key: BatchId) -> Result<(), Error> {
        if self.spreader.is_none()
            || key.proxy >= self.config.replicas()
            || crate::pipeline::partition(key.sequence, key.proxy, self.lanes) != self.lane
        {
            return Err(Error::InvalidCommand);
        }
        Ok(())
    }

    fn retry_spreader(&mut self, out: &mut Vec<OrderEffect>) {
        let spreader = self.spreader.as_mut().unwrap();
        let staged = retry_page(&spreader.staged, &mut spreader.staged_cursor);
        let ready = retry_page(&self.pending, &mut spreader.ready_cursor);
        for key in staged {
            let entry = &self.spreader.as_ref().unwrap().staged[&key];
            if entry.ready && entry.decoded.is_none() {
                if let Some(peer) = entry.next_fetch {
                    self.ask_batch(key, peer, out);
                }
            } else if entry.acknowledgments.is_some() {
                out.push(OrderEffect::Broadcast(PeerMessage::Request(
                    self.known[&key].command.clone(),
                )));
            }
        }
        for key in ready {
            out.push(OrderEffect::Broadcast(PeerMessage::BatchReady(key)));
        }
    }
    fn handle(
        &mut self,
        event: Event,
        out: &mut Vec<OrderEffect>,
        clock: &impl Fn() -> Instant,
    ) -> Result<(), Error> {
        match event {
            Event::Wake => {}
            Event::Admit(c) => {
                if c.proxy != self.id.0 || self.idle(&c) {
                    return Err(Error::InvalidCommand);
                }
                if self.spreader.is_some() {
                    self.stage_payload(c.clone(), false)?;
                    let key = BatchId::of(&c);
                    if let Some(entry) = self.spreader.as_mut().unwrap().staged.get_mut(&key)
                        && entry.acknowledgments.is_none()
                    {
                        entry.acknowledgments = Some(
                            SenderRow::new(
                                usize::from(self.config.replicas()),
                                self.config.quorum(),
                                usize::from(self.id.0),
                                (),
                            )
                            .ok_or(Error::InvalidPeer)?,
                        );
                        entry.origin_started = self.trace_proposals.then(Instant::now);
                    }
                    out.push(OrderEffect::Broadcast(PeerMessage::Request(c)));
                    self.accept_ack(key, None, out);
                } else {
                    self.remember(c.clone())?;
                    out.push(OrderEffect::Broadcast(PeerMessage::Request(c)));
                }
            }
            Event::Client(r) => self.admit_group(vec![r], out)?,
            Event::ClientBatch(requests) => self.admit_group(requests, out)?,
            Event::Peer(sender, m) => {
                if sender.0 >= self.config.replicas() || sender == self.id {
                    return Err(Error::InvalidPeer);
                }
                match m {
                    PeerMessage::Request(c) => {
                        if self.idle(&c) {
                            return Err(Error::InvalidCommand);
                        }
                        if self.spreader.is_some() {
                            self.stage_payload(c.clone(), false)?;
                            let key = BatchId::of(&c);
                            if c.proxy != self.id.0
                                && self.spreader.as_ref().unwrap().staged.contains_key(&key)
                            {
                                out.push(OrderEffect::Send(
                                    PeerId(c.proxy),
                                    PeerMessage::BatchAck(key),
                                ));
                            }
                        } else {
                            self.remember(c)?;
                        }
                    }
                    PeerMessage::BatchAck(key) => {
                        self.check_spreader_key(key)?;
                        if key.proxy != self.id.0 {
                            return Err(Error::InvalidCommand);
                        }
                        self.accept_ack(key, Some(sender), out);
                    }
                    PeerMessage::BatchReady(key) => {
                        self.check_spreader_key(key)?;
                        self.accept_ready(key, sender, out)?;
                    }
                    PeerMessage::BatchFetch(key) => {
                        self.check_spreader_key(key)?;
                        if let Some(known) = self.known.get(&key) {
                            out.push(OrderEffect::Send(
                                sender,
                                PeerMessage::Request(known.command.clone()),
                            ));
                        }
                    }
                    PeerMessage::Consensus { slot, message } => {
                        if slot.0 >= self.ceiling && slot.0 >= self.next_slot().0 {
                            return self.retain_future_consensus(sender, slot, message);
                        }
                        match &message {
                            Message::Proposal(c) if slot.0 >= self.next_slot().0 => {
                                if self.spreader.is_some() {
                                    self.stage_payload(c.clone(), true)?;
                                } else {
                                    self.remember(c.clone())?;
                                }
                            }
                            Message::Proposal(c)
                            | Message::State {
                                value: Value::Command(c),
                                ..
                            }
                            | Message::Vote {
                                vote: crate::Vote::Known(Value::Command(c)),
                                ..
                            } => {
                                self.validate(c)?;
                            }
                            _ => {}
                        }
                        if slot.0 < self.next_slot().0 {
                            out.push(OrderEffect::Send(
                                sender,
                                PeerMessage::Decision {
                                    slot,
                                    value: self.log.as_slice()[slot.0 as usize].clone(),
                                },
                            ));
                        } else {
                            if slot == self.next_slot()
                                && self.active.is_none()
                                && let Message::Proposal(c) = &message
                            {
                                // Idle join: a real peer proposal can supply the
                                // command even if already executed (dedup no-op).
                                self.start(Some(c.clone()), out, clock)?;
                            }
                            if !self
                                .deferred
                                .iter()
                                .any(|(p, s, m)| *p == sender && *s == slot && m == &message)
                            {
                                if self.deferred.len() >= self.limits.max_deferred {
                                    return Err(Error::Capacity);
                                }
                                self.deferred.push((sender, slot, message));
                            }
                        }
                    }
                    PeerMessage::Decision { slot, value } => {
                        if slot.0 >= self.limits.max_log as u64 {
                            return Err(Error::Capacity);
                        }
                        // A log entry was validated before installation. Only
                        // exact full-value equality can bypass re-decoding.
                        if slot.0 < self.next_slot().0
                            && self.log.as_slice()[slot.0 as usize] == value
                        {
                            self.stats.decision_decode_skips =
                                self.stats.decision_decode_skips.saturating_add(1);
                            return Ok(());
                        }
                        let decoded = self.decode_value(&value)?;
                        if slot.0 < self.next_slot().0 {
                            return Err(Error::ConflictingDecision);
                        } else if slot == self.next_slot() && slot.0 < self.ceiling {
                            self.finish(value, Some(decoded), true, out, clock)?;
                        } else {
                            // Learning is independent of the active/merge window.
                            // Retain every valid position, without overwriting.
                            match self.future.offer(slot.0, value) {
                                Learn::Inserted | Learn::Duplicate => {}
                                Learn::Conflict => return Err(Error::ConflictingDecision),
                                Learn::Outside => return Err(Error::Capacity),
                            }
                        }
                    }
                    PeerMessage::CatchUp { from } => {
                        // Bounded page; requester continues on ticks.
                        if let Ok(start) = usize::try_from(from.0) {
                            let mut bytes = 0;
                            for (i, value) in
                                self.log.as_slice().iter().enumerate().skip(start).take(256)
                            {
                                let length = wire::decision_len(value) + wire::PEER_PREFIX;
                                if !fits_bytes(bytes, length, self.catchup_byte_limit) {
                                    break;
                                }
                                bytes += length;
                                self.stats.catchup_decisions =
                                    self.stats.catchup_decisions.saturating_add(1);
                                out.push(OrderEffect::Send(
                                    sender,
                                    PeerMessage::Decision {
                                        slot: Slot(i as u64),
                                        value: value.clone(),
                                    },
                                ));
                            }
                            if bytes != 0 {
                                self.stats.catchup_pages =
                                    self.stats.catchup_pages.saturating_add(1);
                                self.stats.catchup_bytes =
                                    self.stats.catchup_bytes.saturating_add(bytes as u64);
                            }
                        }
                    }
                }
            }
            Event::Tick => {
                // One bounded page request per lane/tick. Rotate sources so
                // a crashed or stale peer cannot permanently monopolize recovery.
                if self.config.replicas() > 1 {
                    let peer = PeerId(self.recovery_peer);
                    self.recovery_peer = (self.recovery_peer + 1) % self.config.replicas();
                    if self.recovery_peer == self.id.0 {
                        self.recovery_peer = (self.recovery_peer + 1) % self.config.replicas();
                    }
                    self.stats.catchup_requests = self.stats.catchup_requests.saturating_add(1);
                    out.push(OrderEffect::Send(
                        peer,
                        PeerMessage::CatchUp {
                            from: self.next_slot(),
                        },
                    ));
                }
                let slot = self.next_slot();
                for message in &self.sent {
                    out.push(OrderEffect::Broadcast(PeerMessage::Consensus {
                        slot,
                        message: message.clone(),
                    }));
                }
                if self.spreader.is_some() {
                    self.retry_spreader(out);
                } else {
                    for pending in self.pending.values().take(RETRY_BATCHES_PER_TICK) {
                        out.push(OrderEffect::Broadcast(PeerMessage::Request(
                            pending.command.clone(),
                        )));
                    }
                }
            }
        }
        Ok(())
    }
    // Receipt does not confer eligibility. In particular, do not remember or
    // stage proposals for a closed window: that would change current-slot
    // selection and spreader readiness. Replay through the ordinary handler.
    fn retain_future_consensus(
        &mut self,
        sender: PeerId,
        slot: Slot,
        message: Message,
    ) -> Result<(), Error> {
        self.stats.future_consensus_received =
            self.stats.future_consensus_received.saturating_add(1);
        if self
            .future_consensus
            .get(&slot.0)
            .is_some_and(|row| row.iter().any(|(p, m)| *p == sender && m == &message))
        {
            self.stats.future_consensus_duplicates =
                self.stats.future_consensus_duplicates.saturating_add(1);
            return Ok(());
        }
        let charge = wire::consensus_len(&message) + wire::PEER_PREFIX;
        // A saturated speculative buffer must not fail the active lane.
        // The existing replay/catch-up protocol repairs explicitly counted loss.
        let refusal = if slot.0 >= self.limits.max_log as u64 {
            Some(&mut self.stats.future_consensus_slot_drops)
        } else if self.future_consensus_len >= FUTURE_CONSENSUS_LIMIT.min(self.limits.max_deferred)
        {
            Some(&mut self.stats.future_consensus_count_drops)
        } else if !fits_bytes(self.future_consensus_bytes, charge, self.future_byte_limit) {
            Some(&mut self.stats.future_consensus_byte_drops)
        } else {
            None
        };
        if let Some(counter) = refusal {
            *counter = counter.saturating_add(1);
            self.stats.future_consensus_dropped =
                self.stats.future_consensus_dropped.saturating_add(1);
            return Ok(());
        }
        match &message {
            Message::Proposal(c)
            | Message::State {
                value: Value::Command(c),
                ..
            }
            | Message::Vote {
                vote: crate::Vote::Known(Value::Command(c)),
                ..
            } => {
                self.validate(c)?;
            }
            _ => {}
        }
        self.future_consensus
            .entry(slot.0)
            .or_default()
            .push((sender, message));
        self.future_consensus_len += 1;
        self.future_consensus_bytes += charge;
        self.stats.future_consensus_retained =
            self.stats.future_consensus_retained.saturating_add(1);
        Ok(())
    }

    fn take_future_consensus(&mut self, slot: Slot) -> Vec<(PeerId, Message)> {
        let messages = self.future_consensus.remove(&slot.0).unwrap_or_default();
        self.future_consensus_len -= messages.len();
        self.future_consensus_bytes -= messages
            .iter()
            .map(|(_, message)| wire::consensus_len(message) + wire::PEER_PREFIX)
            .sum::<usize>();
        messages
    }

    fn admit_group(
        &mut self,
        requests: Vec<Request>,
        out: &mut Vec<OrderEffect>,
    ) -> Result<(), Error> {
        if requests.is_empty() || requests.len() > MAX_BATCH {
            return Err(Error::InvalidCommand);
        }
        let ordered = self.ordered.as_ref().ok_or(Error::InvalidCommand)?;
        let mut fresh = Vec::new();
        for r in requests {
            if ordered.contains(&r.id) {
                out.push(OrderEffect::Lookup(r));
            } else {
                // Do not mutate a previously disseminated batch. Retries
                // may enter another batch; per-request dedup makes them safe.
                fresh.push(r);
            }
        }
        for group in fresh.chunks(self.batch_size) {
            let c = batch::build(group, self.id, self.proxy_seq).ok_or(Error::InvalidCommand)?;
            self.proxy_seq = self.proxy_seq.checked_add(1).ok_or(Error::Exhausted)?;
            self.remember(c.clone())?;
            out.push(OrderEffect::Broadcast(PeerMessage::Request(c)));
        }
        Ok(())
    }
    fn start(
        &mut self,
        fallback: Option<Command>,
        out: &mut Vec<OrderEffect>,
        clock: &impl Fn() -> Instant,
    ) -> Result<(), Error> {
        if self.active.is_some() || self.next_slot().0 >= self.ceiling {
            return Ok(());
        }
        let idle = if self.idle_proposals && self.lanes > 1 && self.next_slot().0 < self.demand {
            Some(crate::pipeline::idle_command(self.lane))
        } else {
            None
        };
        if let Some(c) = self
            .pending
            .first_key_value()
            .map(|(_, v)| v.command.clone())
            .or(fallback.filter(|c| self.idle_proposals || !self.idle(c)))
            .or(idle)
        {
            let idle = self.idle(&c);
            if idle
                && self.idle_wait.is_none()
                && !self.idle_grace.is_zero()
                && self.spreader.as_ref().is_some_and(|s| !s.staged.is_empty())
            {
                let started = clock();
                let deadline = started
                    .checked_add(self.idle_grace)
                    .ok_or(Error::Exhausted)?;
                self.idle_wait = Some(IdleWait { started, deadline });
                self.stats.idle_grace_started = self.stats.idle_grace_started.saturating_add(1);
                return Ok(());
            }
            if let Some(wait) = &self.idle_wait {
                let now = clock();
                if idle && now < wait.deadline {
                    return Ok(());
                }
                let wait = self.idle_wait.take().unwrap();
                let before_deadline = now < wait.deadline;
                self.record_idle_wait(wait, now);
                if idle {
                    self.stats.idle_grace_expired = self.stats.idle_grace_expired.saturating_add(1);
                } else {
                    self.stats.idle_grace_ready = self.stats.idle_grace_ready.saturating_add(1);
                    if before_deadline {
                        self.stats.idle_grace_early_ready =
                            self.stats.idle_grace_early_ready.saturating_add(1);
                    }
                }
            }
            if self.log.len() >= self.limits.max_log {
                return Err(Error::Capacity);
            }
            let slot = self.next_slot();
            let (r, step) = Replica::new(self.config, self.id, slot, c.clone())?;
            let global = slot
                .0
                .wrapping_mul(self.lanes as u64)
                .wrapping_add(self.lane as u64);
            if self.trace_proposals && sample_slot(global) {
                out.push(OrderEffect::ProposalSample {
                    slot,
                    batch: BatchId::of(&c),
                    pending: self.pending.len(),
                    staged: self.spreader.as_ref().map_or(0, |s| s.staged.len()),
                    idle,
                });
            }
            self.active = Some(r);
            self.core_effects(slot, step.effects, out, clock)?;
        }
        Ok(())
    }
    fn core_effects(
        &mut self,
        slot: Slot,
        effects: Vec<CoreEffect>,
        out: &mut Vec<OrderEffect>,
        clock: &impl Fn() -> Instant,
    ) -> Result<(), Error> {
        // A one-node instance may emit several effects in one call.
        let mut work: std::collections::VecDeque<_> = effects.into();
        while let Some(e) = work.pop_front() {
            match e {
                CoreEffect::Broadcast(message) => {
                    if self.sent.len() >= self.limits.max_deferred {
                        return Err(Error::Capacity);
                    }
                    self.sent.push(message.clone());
                    out.push(OrderEffect::Broadcast(PeerMessage::Consensus {
                        slot,
                        message,
                    }));
                }
                CoreEffect::RequestCoin(phase) => {
                    self.stats.coin_requests = self.stats.coin_requests.saturating_add(1);
                    let bit = coin(self.seed, slot, phase);
                    let r = self.active.as_mut().ok_or(Error::Failed)?;
                    work.extend(r.coin(phase, bit)?.effects);
                }
                CoreEffect::Decide(value) => {
                    let phase = self.active.as_ref().ok_or(Error::Failed)?.phase().0;
                    self.stats.local_decisions = self.stats.local_decisions.saturating_add(1);
                    self.stats.local_phases = self
                        .stats
                        .local_phases
                        .saturating_add(phase.saturating_add(1));
                    if phase == 0 {
                        self.stats.local_fast = self.stats.local_fast.saturating_add(1);
                    } else {
                        self.stats.local_slow = self.stats.local_slow.saturating_add(1);
                    }
                    self.finish(value, None, false, out, clock)?;
                }
            }
        }
        Ok(())
    }
    fn finish(
        &mut self,
        value: Value,
        validated: Option<DecodedBatch>,
        announce: bool,
        out: &mut Vec<OrderEffect>,
        clock: &impl Fn() -> Instant,
    ) -> Result<(), Error> {
        if self.log.len() >= self.limits.max_log {
            return Err(Error::Capacity);
        }
        let slot = self.next_slot();
        if let Some(r) = &self.active
            && let Some(d) = r.decision()
            && d != value
        {
            return Err(Error::ConflictingDecision);
        }
        if let Some(v) = self.future.take(slot.0)
            && v != value
        {
            return Err(Error::ConflictingDecision);
        }
        let decoded = match validated {
            Some(batch) => batch,
            None => self.decode_value(&value)?,
        };
        let requests = decoded.as_slice();
        if let Value::Command(c) = &value {
            self.remember_validated(c.clone(), decoded.clone())?;
        }
        if decoded.is_empty() {
            self.stats.empty = self.stats.empty.saturating_add(1);
            if matches!(value, Value::Command(_)) {
                self.stats.idle = self.stats.idle.saturating_add(1);
            }
        } else {
            self.stats.nonempty = self.stats.nonempty.saturating_add(1);
            self.stats.batch_entries = self
                .stats
                .batch_entries
                .saturating_add(decoded.len() as u64);
        }
        if !self.log.append(slot.0, value.clone()) {
            return Err(Error::ConflictingDecision);
        }
        if let Some(wait) = self.idle_wait.take() {
            self.record_idle_wait(wait, clock());
            self.stats.idle_grace_learned = self.stats.idle_grace_learned.saturating_add(1);
        }
        self.stats.installed = self.stats.installed.saturating_add(1);
        if announce {
            self.stats.learned = self.stats.learned.saturating_add(1);
        }
        if let Some(ordered) = &mut self.ordered {
            let ids: BTreeSet<_> = requests.iter().map(|request| request.id).collect();
            for &id in &ids {
                if ordered.insert(id) {
                    self.stats.new_requests = self.stats.new_requests.saturating_add(1);
                }
            }
            if !ids.is_empty() {
                self.stats.pending_batches_examined = self
                    .stats
                    .pending_batches_examined
                    .saturating_add(self.pending.len() as u64);
                self.pending.retain(|_, pending| {
                    let rs = pending.decoded.as_slice();
                    !rs.iter().any(|r| ids.contains(&r.id))
                        || !rs.iter().all(|r| ordered.contains(&r.id))
                });
            }
        } else if let Value::Command(c) = &value
            && !decoded.is_empty()
        {
            let key = BatchId::of(c);
            let known = self.known.get_mut(&key).ok_or(Error::ConflictingOrder)?;
            if !known.installed {
                self.stats.new_requests =
                    self.stats.new_requests.saturating_add(decoded.len() as u64);
                known.installed = true;
                if let Some(p) = &mut self.identity_profile {
                    p.installed += 1;
                    p.uninstalled_body_bytes -= body_bytes(&known.command);
                }
            }
            self.pending.remove(&key);
            if let Some(spreader) = &mut self.spreader {
                spreader.staged.remove(&key);
            }
        }
        out.push(OrderEffect::Apply(slot, value.clone(), decoded));
        self.active = None;
        self.sent.clear();
        self.deferred.retain(|(_, s, _)| s.0 > slot.0);
        let superseded = self.take_future_consensus(slot).len() as u64;
        self.stats.future_consensus_superseded = self
            .stats
            .future_consensus_superseded
            .saturating_add(superseded);
        out.push(OrderEffect::Broadcast(PeerMessage::Decision {
            slot,
            value,
        }));
        Ok(())
    }
    fn pump(
        &mut self,
        out: &mut Vec<OrderEffect>,
        clock: &impl Fn() -> Instant,
    ) -> Result<(), Error> {
        // Iterate while progress is made; never spin on a future-phase event.
        loop {
            if self.next_slot().0 >= self.ceiling {
                return Ok(());
            }
            if let Some(v) = self.future.take(self.next_slot().0) {
                self.finish(v, None, true, out, clock)?;
                continue;
            }
            let slot = self.next_slot();
            for (sender, message) in self.take_future_consensus(slot) {
                self.stats.future_consensus_replayed =
                    self.stats.future_consensus_replayed.saturating_add(1);
                self.handle(
                    Event::Peer(sender, PeerMessage::Consensus { slot, message }),
                    out,
                    clock,
                )?;
            }
            if self.active.is_none() {
                let fallback = self.deferred.iter().find_map(|(_, s, m)| {
                    if *s == self.next_slot()
                        && let Message::Proposal(c) = m
                        && (self.idle_proposals || !self.idle(c))
                    {
                        Some(c.clone())
                    } else {
                        None
                    }
                });
                let before = self.next_slot();
                self.start(fallback, out, clock)?;
                if self.next_slot() != before {
                    continue;
                }
            }
            if self.active.is_none() {
                return Ok(());
            }
            let slot = self.next_slot();
            let mut progress = false;
            let mut i = 0;
            while i < self.deferred.len() {
                let (sender, s, message) = self.deferred[i].clone();
                if s != slot {
                    i += 1;
                    continue;
                }
                let step = self
                    .active
                    .as_mut()
                    .ok_or(Error::Failed)?
                    .receive(Envelope {
                        slot,
                        sender,
                        message,
                    })?;
                if step.status == Status::Deferred {
                    i += 1;
                    continue;
                }
                self.deferred.swap_remove(i);
                progress = true;
                self.core_effects(slot, step.effects, out, clock)?;
                if self.next_slot() != slot {
                    break;
                }
            }
            if !progress {
                return Ok(());
            }
        }
    }
}
/// Synchronous adapter for deterministic simulations. Production uses
/// the same Orderer and an independently scheduled application owner.
pub struct Engine {
    orderer: Orderer,
    ledger: BatchLedger,
}
impl Engine {
    pub fn new(config: Config, id: PeerId, seed: u64, limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            orderer: Orderer::new(config, id, seed, limits)?,
            ledger: BatchLedger::default(),
        })
    }
    pub fn set_batch_size(&mut self, size: usize) -> Result<(), Error> {
        self.orderer.set_batch_size(size)
    }
    pub fn stats(&self) -> Stats {
        self.orderer.stats()
    }
    pub fn log(&self) -> &[Value] {
        self.orderer.log()
    }
    pub fn next_slot(&self) -> Slot {
        self.orderer.next_slot()
    }
    pub fn failed(&self) -> bool {
        self.orderer.failed()
    }
    pub fn local_value(&self, key: u32) -> Option<u64> {
        self.ledger.get(key)
    }
    pub fn completed(&self, r: Request) -> Option<Response> {
        self.ledger.completed(r)
    }
    pub fn step(&mut self, event: Event) -> Result<Vec<Effect>, Error> {
        let mut out = Vec::new();
        for e in self.orderer.step(event)? {
            match e {
                OrderEffect::Send(p, m) => out.push(Effect::Send(p, m)),
                OrderEffect::Broadcast(m) => out.push(Effect::Broadcast(m)),
                OrderEffect::ProposalSample { .. } => {}
                OrderEffect::Apply(slot, value, decoded) => {
                    for (id, result) in self
                        .ledger
                        .commit_decoded(slot.0, value, decoded.as_slice())
                        .map_err(|_| Error::InvalidCommand)?
                    {
                        out.push(Effect::Reply(id, result));
                    }
                }
                OrderEffect::Lookup(r) => {
                    let result = self.ledger.completed(r).ok_or(Error::Failed)?;
                    out.push(Effect::Reply(r.id, result));
                }
            }
        }
        Ok(out)
    }
}

/// A deterministic indexed experiment coin, not a probabilistic-liveness proof.
fn coin(seed: u64, slot: Slot, phase: Phase) -> bool {
    let mut x =
        seed ^ slot.0.wrapping_mul(0x9e3779b97f4a7c15) ^ phase.0.wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    (x ^ (x >> 31)) & 1 == 1
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use crate::request::Operation;

    fn put(sequence: u64) -> Request {
        Request {
            id: RequestId {
                client: 7,
                sequence,
            },
            operation: Operation::Put {
                key: 0,
                value: sequence,
            },
        }
    }

    fn boundary_policy(canonical: bool) -> crate::v16_policy::Policy {
        use crate::v16_policy::Policy;
        let application = crate::v16_application::Limits {
            scan_entries: 8,
            delete_entries: 8,
            response_bytes: 4096,
            change_bytes: 8192,
        };
        let commands = crate::v16_wire::CommandLimits {
            batch_bytes: 4096,
            operations: 8,
            key_bytes: 64,
            value_bytes: 64,
        };
        if canonical {
            Policy::new(application, commands).unwrap()
        } else {
            Policy::point(application, commands).unwrap()
        }
    }

    fn boundary_command(policy: crate::v16_policy::Policy, sequence: u64, byte: u8) -> Command {
        let id = BatchId::new(
            PeerId(0),
            RequestId {
                client: 100,
                sequence: 200,
            },
            sequence,
        );
        let body = if policy.is_canonical() {
            use crate::v16_application::Operation;
            use crate::v16_wire::CommandBatch;
            let value = crate::payload::SharedPayload::from_vec(vec![byte], 64).unwrap();
            let command = CommandBatch::encode(
                &[
                    Operation::Put {
                        key: b"a",
                        value: &value,
                        prev_kv: false,
                    },
                    Operation::Put {
                        key: b"b",
                        value: &value,
                        prev_kv: true,
                    },
                ],
                policy.commands(),
            )
            .unwrap();
            command.payload().share()
        } else {
            use crate::binary::BinaryOperation;
            let bytes = crate::binary::encode(
                &[
                    BinaryOperation::Put {
                        key: b"a".to_vec(),
                        value: vec![byte],
                    },
                    BinaryOperation::Put {
                        key: b"b".to_vec(),
                        value: vec![byte],
                    },
                ],
                8,
            )
            .unwrap();
            crate::payload::SharedPayload::from_vec(bytes, 4096).unwrap()
        };
        batch::build_binary(body, id)
    }

    // All command-bearing paths, including learned/catch-up Decision.
    fn boundary_event(path: usize, command: Command, slot: Slot) -> Event {
        let message = match path {
            0 => return Event::Admit(command),
            1 => PeerMessage::Request(command),
            2 => PeerMessage::Consensus {
                slot,
                message: Message::Proposal(command),
            },
            3 => PeerMessage::Consensus {
                slot,
                message: Message::State {
                    phase: Phase(0),
                    value: Value::Command(command),
                },
            },
            4 => PeerMessage::Consensus {
                slot,
                message: Message::Vote {
                    phase: Phase(0),
                    vote: crate::Vote::Known(Value::Command(command)),
                },
            },
            5 => PeerMessage::Decision {
                slot,
                value: Value::Command(command),
            },
            _ => unreachable!(),
        };
        Event::Peer(PeerId(1), message)
    }

    fn boundary_orderer(policy: crate::v16_policy::Policy, ceiling: u64) -> Orderer {
        let mut orderer =
            Orderer::new_stateless(Config::new(3).unwrap(), PeerId(0), 1, Limits::default())
                .unwrap();
        orderer.configure_policy(policy);
        orderer.set_window(ceiling, 0);
        orderer
    }

    #[test]
    fn policy_bound_identity_rejects_conflicts_across_every_accepted_path() {
        for canonical in [false, true] {
            let policy = boundary_policy(canonical);
            for ceiling in [0, 1] {
                for first in 0..6 {
                    for second in 0..6 {
                        let mut o = boundary_orderer(policy, ceiling);
                        let a = boundary_command(policy, 0, 1);
                        let b = boundary_command(policy, 0, 2);
                        assert_eq!(BatchId::of(&a), BatchId::of(&b));
                        o.step(boundary_event(first, a, Slot(0))).unwrap();
                        let before = o.log().to_vec();
                        assert_eq!(
                            o.step(boundary_event(second, b, Slot(0))),
                            Err(Error::ConflictingOrder),
                            "canonical={canonical} ceiling={ceiling} first={first} second={second}"
                        );
                        assert_eq!(o.log(), before.as_slice());
                        assert!(o.failed());
                    }
                }
            }
        }
    }

    #[test]
    fn policy_bound_malformed_bodies_fail_at_wire_and_lane_boundaries() {
        for canonical in [false, true] {
            let policy = boundary_policy(canonical);
            let good = boundary_command(policy, 0, 7);
            let mut bytes = good.tail.binary().unwrap().as_slice().to_vec();
            bytes.pop();
            let bad = batch::build_binary(
                crate::payload::SharedPayload::from_vec(bytes, 4096).unwrap(),
                BatchId::of(&good),
            );
            for path in 0..6 {
                let mut o = boundary_orderer(policy, 0);
                if let Event::Peer(_, message) = boundary_event(path, good.clone(), Slot(0)) {
                    assert_eq!(
                        wire::decode_in_policy(&wire::encode(message.clone()), None, Some(policy)),
                        Ok(message)
                    );
                }
                let event = boundary_event(path, bad.clone(), Slot(0));
                if let Event::Peer(_, message) = &event {
                    assert_eq!(
                        wire::decode_in_policy(&wire::encode(message.clone()), None, Some(policy)),
                        Err(wire::DecodeError::Invalid)
                    );
                }
                assert_eq!(o.step(event), Err(Error::InvalidCommand));
                assert!(o.known.is_empty());
                assert!(o.log().is_empty());
                assert_eq!(o.future.len(), 0);
                assert_eq!(o.future_consensus_len, 0);
            }
        }
    }

    #[test]
    fn identity_profile_counts_binding_install_replay_and_conflict() {
        let policy = boundary_policy(true);
        let mut o = boundary_orderer(policy, 3);
        o.configure_identity_profile(1);
        let command = boundary_command(policy, 0, 1);
        let bytes = body_bytes(&command);
        o.step(boundary_event(3, command.clone(), Slot(0))).unwrap();
        {
            let p = o.identity_profile.as_ref().unwrap();
            assert_eq!(p.insertions, 1);
            assert_eq!(p.uninstalled_body_bytes, bytes);
            assert_eq!(p.installed, 0);
        }
        o.step(boundary_event(5, command.clone(), Slot(0))).unwrap();
        o.step(boundary_event(5, command, Slot(1))).unwrap();
        assert_eq!(
            o.step(boundary_event(5, boundary_command(policy, 0, 2), Slot(2))),
            Err(Error::ConflictingOrder)
        );
        let p = o.identity_profile.as_ref().unwrap();
        assert_eq!(p.insertions, 1);
        assert_eq!(p.installed, 1);
        assert_eq!(p.uninstalled_body_bytes, 0);
        assert_eq!(p.conflicts, 1);
        assert_eq!(p.peak_uninstalled, 1);
        assert_eq!(p.validations, p.validation_samples);
        assert_eq!(p.bind_calls, p.bind_samples);
        assert_eq!(p.lookups, p.lookup_samples);
    }

    #[test]
    fn identity_profile_counts_capacity_failure_without_eviction() {
        let policy = boundary_policy(true);
        let mut o = Orderer::new_stateless(
            Config::new(3).unwrap(),
            PeerId(0),
            1,
            Limits {
                max_log: 1,
                max_pending: 1,
                ..Limits::default()
            },
        )
        .unwrap();
        o.configure_policy(policy);
        o.configure_identity_profile(1);
        o.set_window(0, 0);
        for sequence in 0..2 {
            o.step(boundary_event(
                3,
                boundary_command(policy, sequence, 1),
                Slot(0),
            ))
            .unwrap();
        }
        assert_eq!(
            o.step(boundary_event(3, boundary_command(policy, 2, 1), Slot(0))),
            Err(Error::Capacity)
        );
        let p = o.identity_profile.as_ref().unwrap();
        assert_eq!(p.capacity_failures, 1);
        assert_eq!(p.insertions, 2);
        assert_eq!(p.installed, 0);
        assert_eq!(o.known.len(), 2);
    }

    #[test]
    fn policy_bound_future_capacity_drop_does_not_bind_or_stage() {
        for canonical in [false, true] {
            let policy = boundary_policy(canonical);
            let mut o = Orderer::new_stateless(
                Config::new(3).unwrap(),
                PeerId(0),
                1,
                Limits {
                    max_deferred: 1,
                    ..Limits::default()
                },
            )
            .unwrap();
            o.configure_policy(policy);
            o.set_window(0, 0);
            let first = boundary_command(policy, 0, 1);
            let dropped = boundary_command(policy, 1, 2);
            o.step(boundary_event(2, first, Slot(0))).unwrap();
            o.step(boundary_event(2, dropped.clone(), Slot(1))).unwrap();
            assert_eq!(o.known.len(), 1);
            assert!(!o.known.contains_key(&BatchId::of(&dropped)));
            assert_eq!(o.stats().future_consensus_count_drops, 1);
            assert!(o.pending.is_empty());
            let accepted = boundary_command(policy, 1, 3);
            o.step(boundary_event(1, accepted, Slot(0))).unwrap();
            assert_eq!(o.known.len(), 2);
            assert_eq!(o.pending.len(), 1);
        }
    }

    #[test]
    fn canonical_policy_rejects_other_formats_and_invalid_idle_envelopes() {
        let canonical = boundary_policy(true);
        let point = boundary_policy(false);
        let mut scalar = batch::build_submission(
            [Operation::Get { key: 0 }].into_iter(),
            BatchId::of(&boundary_command(canonical, 0, 1)),
        )
        .unwrap();
        for (policy, wrong) in [
            (canonical, boundary_command(point, 0, 1)),
            (point, boundary_command(canonical, 0, 1)),
            (canonical, scalar.clone()),
        ] {
            let message = PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(wrong.clone()),
            };
            assert_eq!(
                wire::decode_in_policy(&wire::encode(message), None, Some(policy)),
                Err(wire::DecodeError::Invalid)
            );
            let mut o = boundary_orderer(policy, 1);
            assert_eq!(
                o.step(boundary_event(5, wrong, Slot(0))),
                Err(Error::InvalidCommand)
            );
        }
        let marker = crate::pipeline::idle_command(0);
        let mut message = PeerMessage::Consensus {
            slot: Slot(0),
            message: Message::Proposal(marker),
        };
        assert_eq!(
            wire::decode_in_policy(&wire::encode(message.clone()), None, Some(canonical)),
            Ok(message.clone())
        );
        scalar.proxy = u16::MAX;
        message = PeerMessage::Consensus {
            slot: Slot(0),
            message: Message::Proposal(scalar),
        };
        assert_eq!(
            wire::decode_in_policy(&wire::encode(message), None, Some(canonical)),
            Err(wire::DecodeError::Invalid)
        );
    }

    #[test]
    fn policy_bound_exact_replay_and_fresh_identity_remain_distinct() {
        for canonical in [false, true] {
            let policy = boundary_policy(canonical);
            let mut o = boundary_orderer(policy, 3);
            for (slot, sequence) in [(0, 0), (1, 0), (2, 1)] {
                // Independently allocate the same bytes, not just Arc clones.
                let command = boundary_command(policy, sequence, 9);
                let effects = o.step(boundary_event(5, command, Slot(slot))).unwrap();
                assert!(effects.iter().any(|effect| matches!(
                    effect,
                    OrderEffect::Apply(Slot(s), _, decoded) if *s == slot && decoded.len() == 2
                )));
            }
            assert_eq!(o.known.len(), 2);
            assert_eq!(o.stats().new_requests, 4);
            assert_eq!(o.next_slot(), Slot(3));
            assert_eq!(
                o.step(boundary_event(5, boundary_command(policy, 0, 8), Slot(3))),
                Err(Error::ConflictingOrder)
            );
        }
    }

    #[test]
    fn overlapping_pending_batches_reuse_decodes_and_retire_only_when_covered() {
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(0, 0);
        let (a, b, c, d) = (put(1), put(2), put(3), put(4));
        let covered = batch::build(&[a], PeerId(1), 0).unwrap();
        let overlapping = batch::build(&[a, b], PeerId(1), 1).unwrap();
        let unrelated = batch::build(&[d], PeerId(1), 2).unwrap();
        for command in [covered, overlapping.clone(), unrelated] {
            o.step(Event::Peer(
                PeerId(1),
                PeerMessage::Request(command.clone()),
            ))
            .unwrap();
        }
        assert_eq!(o.stats().batch_decodes, 3);
        let installed = batch::build(&[a, c], PeerId(2), 0).unwrap();
        o.set_window(1, 0);
        let effects = o
            .step(Event::Peer(
                PeerId(2),
                PeerMessage::Decision {
                    slot: Slot(0),
                    value: Value::Command(installed.clone()),
                },
            ))
            .unwrap();
        assert!(effects.iter().any(|e| matches!(e,
            OrderEffect::Apply(Slot(0), Value::Command(value), batch)
                if *value == installed && batch.as_slice() == [a, c]
        )));
        assert_eq!(o.stats().batch_decodes, 4);
        assert_eq!(o.stats().pending_batches_examined, 4);
        assert_eq!(
            o.pending
                .keys()
                .map(|key| (key.sequence, key.proxy))
                .collect::<Vec<_>>(),
            [(1, 1), (2, 1)]
        );

        o.set_window(2, 0);
        let effects = o
            .step(Event::Peer(
                PeerId(1),
                PeerMessage::Decision {
                    slot: Slot(1),
                    value: Value::Command(overlapping.clone()),
                },
            ))
            .unwrap();
        assert!(effects.iter().any(|e| matches!(e,
            OrderEffect::Apply(Slot(1), Value::Command(c), batch)
                if *c == overlapping && batch.as_slice() == [a, b]
        )));
        let stats = o.stats();
        assert_eq!(stats.batch_decodes, 4);
        assert_eq!(stats.batch_decode_reuses, 1);
        assert_eq!(stats.pending_batches_examined, 6);
        assert_eq!(stats.new_requests, 3);
        assert_eq!(
            o.pending
                .keys()
                .map(|key| (key.sequence, key.proxy))
                .collect::<Vec<_>>(),
            [(2, 1)]
        );
    }

    fn spreader_test_orderer(n: u16, own: u16) -> Orderer {
        let mut o =
            Orderer::new_stateless(Config::new(n).unwrap(), PeerId(own), 1, Limits::default())
                .unwrap();
        o.configure_spreader(true, false);
        o.set_window(8, 0);
        o
    }

    fn spreader_test_batch(sequence: u64) -> (BatchId, Command) {
        let key = BatchId {
            sequence,
            proxy: 0,
            incarnation: RequestId {
                client: 3,
                sequence: 7,
            },
        };
        (
            key,
            batch::build_submission([put(sequence + 1).operation].into_iter(), key).unwrap(),
        )
    }

    fn remote(o: &mut Orderer, sender: u16, m: PeerMessage) -> Vec<OrderEffect> {
        o.step(Event::Peer(PeerId(sender), m)).unwrap()
    }

    fn launched(effects: &[OrderEffect], command: &Command) -> bool {
        effects.iter().any(|effect| matches!(effect,
            OrderEffect::Broadcast(PeerMessage::Consensus { message: Message::Proposal(c), .. }) if c == command))
    }

    fn grace_orderer() -> Orderer {
        let mut o = spreader_test_orderer(3, 1);
        o.configure_lane(0, 2);
        o.configure_idle_grace(Duration::from_micros(50));
        o.set_window(4, 0);
        o
    }

    #[test]
    fn disabled_idle_proposals_wait_for_a_real_batch() {
        let mut o = grace_orderer();
        o.configure_idle_proposals(false);
        o.set_window(4, 1);
        let marker = crate::pipeline::idle_command(0);
        assert!(o.step(Event::Wake).unwrap().is_empty());
        assert!(
            remote(
                &mut o,
                2,
                PeerMessage::Consensus {
                    slot: Slot(0),
                    message: Message::Proposal(marker.clone()),
                },
            )
            .is_empty()
        );
        assert_eq!(o.next_slot(), Slot(0));

        let (key, command) = spreader_test_batch(0);
        remote(&mut o, 0, PeerMessage::Request(command.clone()));
        assert_eq!(o.idle_deadline(), None);
        assert!(launched(
            &remote(&mut o, 0, PeerMessage::BatchReady(key)),
            &command
        ));
    }

    #[test]
    fn disabled_idle_proposals_preserve_empty_learning_and_deferred_real_join() {
        let mut o = grace_orderer();
        o.configure_idle_proposals(false);
        o.set_window(4, 2);
        let (key, command) = spreader_test_batch(0);
        let marker = crate::pipeline::idle_command(0);
        remote(&mut o, 0, PeerMessage::Request(command.clone()));
        assert!(launched(
            &remote(&mut o, 0, PeerMessage::BatchReady(key)),
            &command
        ));
        for (sender, proposal) in [(2, marker.clone()), (0, command.clone())] {
            assert!(
                remote(
                    &mut o,
                    sender,
                    PeerMessage::Consensus {
                        slot: Slot(1),
                        message: Message::Proposal(proposal),
                    },
                )
                .is_empty()
            );
        }
        let effects = remote(
            &mut o,
            0,
            PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(command.clone()),
            },
        );
        // Applying the batch retires it from the ready queue. The deferred real
        // proposal can still join the next slot when an idle proposal precedes it.
        assert!(launched(&effects, &command));
        assert!(!launched(&effects, &marker));
        let effects = remote(
            &mut o,
            2,
            PeerMessage::Decision {
                slot: Slot(1),
                value: Value::Empty,
            },
        );
        assert!(effects.iter().any(|effect| matches!(effect,
            OrderEffect::Apply(Slot(1), Value::Empty, batch) if batch.as_slice().is_empty())));
        assert_eq!(o.log(), &[Value::Command(command.clone()), Value::Empty]);
    }

    fn grace_event(o: &mut Orderer, now: Instant, event: Event) -> Vec<OrderEffect> {
        o.step_with_clock(event, || now).unwrap()
    }

    fn staged_grace(now: Instant) -> (Orderer, BatchId, Command) {
        let mut o = grace_orderer();
        let (key, command) = spreader_test_batch(0);
        grace_event(
            &mut o,
            now,
            Event::Peer(PeerId(0), PeerMessage::Request(command.clone())),
        );
        o.set_window(4, 1);
        let effects = grace_event(&mut o, now, Event::Wake);
        assert!(effects.is_empty());
        assert_eq!(o.stats().idle_grace_started, 1);
        (o, key, command)
    }

    #[test]
    fn idle_grace_requires_staged_work() {
        let mut o = grace_orderer();
        o.set_window(4, 1);
        let effects = grace_event(&mut o, Instant::now(), Event::Wake);
        assert!(launched(&effects, &crate::pipeline::idle_command(0)));
        assert_eq!(o.stats().idle_grace_started, 0);
        assert_eq!(o.idle_deadline(), None);
    }

    #[test]
    fn idle_fallback_and_repeated_wakes_cannot_restart_or_bypass_grace() {
        let now = Instant::now();
        let (mut o, _, _) = staged_grace(now);
        let deadline = now + Duration::from_micros(50);
        let marker = crate::pipeline::idle_command(0);
        let peer_idle = Event::Peer(
            PeerId(2),
            PeerMessage::Consensus {
                slot: Slot(0),
                message: Message::Proposal(marker.clone()),
            },
        );
        for (us, ev) in [(1, peer_idle.clone()), (30, Event::Wake), (49, peer_idle)] {
            assert!(!launched(
                &grace_event(&mut o, now + Duration::from_micros(us), ev),
                &marker
            ));
            assert_eq!(o.idle_deadline(), Some(deadline));
        }
        let effects = grace_event(&mut o, deadline + Duration::from_micros(4), Event::Wake);
        assert!(launched(&effects, &marker));
        let stats = o.stats();
        assert_eq!((stats.idle_grace_started, stats.idle_grace_expired), (1, 1));
        assert_eq!(
            (stats.idle_grace_wait_ns, stats.idle_grace_overrun_ns),
            (54_000, 4_000)
        );
        assert_eq!(o.idle_deadline(), None);
    }

    #[test]
    fn ready_proposal_wins_during_grace_and_updates_outcome() {
        let now = Instant::now();
        let (mut o, key, command) = staged_grace(now);
        let at = now + Duration::from_micros(20);
        let effects = grace_event(
            &mut o,
            at,
            Event::Peer(PeerId(0), PeerMessage::BatchReady(key)),
        );
        assert!(launched(&effects, &command));
        assert!(!launched(&effects, &crate::pipeline::idle_command(0)));
        let stats = o.stats();
        assert_eq!(
            (
                stats.idle_grace_ready,
                stats.idle_grace_early_ready,
                stats.idle_grace_expired
            ),
            (1, 1, 0)
        );
        assert_eq!(
            (stats.idle_grace_wait_ns, stats.idle_grace_overrun_ns),
            (20_000, 0)
        );
        assert_eq!(o.idle_deadline(), None);
    }

    #[test]
    fn real_peer_proposal_can_resolve_grace_after_the_deadline_before_timer_service() {
        let now = Instant::now();
        let (mut o, _, command) = staged_grace(now);
        let effects = grace_event(
            &mut o,
            now + Duration::from_micros(53),
            Event::Peer(
                PeerId(2),
                PeerMessage::Consensus {
                    slot: Slot(0),
                    message: Message::Proposal(command.clone()),
                },
            ),
        );
        assert!(launched(&effects, &command));
        let stats = o.stats();
        assert_eq!(stats.idle_grace_ready, 1);
        assert_eq!(stats.idle_grace_early_ready, 0);
        assert_eq!(stats.idle_grace_expired, 0);
        assert_eq!(stats.idle_grace_overrun_ns, 3_000);
        assert_eq!(o.idle_deadline(), None);
    }

    #[test]
    fn learned_decision_does_not_wait_and_next_slot_has_its_own_deadline() {
        let now = Instant::now();
        let (mut o, _, command) = staged_grace(now);
        let (_, other) = spreader_test_batch(2);
        grace_event(
            &mut o,
            now,
            Event::Peer(PeerId(0), PeerMessage::Request(other)),
        );
        let at = now + Duration::from_micros(30);
        let effects = grace_event(
            &mut o,
            at,
            Event::Peer(
                PeerId(0),
                PeerMessage::Decision {
                    slot: Slot(0),
                    value: Value::Command(command.clone()),
                },
            ),
        );
        assert!(effects.iter().any(|effect| matches!(effect, OrderEffect::Apply(Slot(0), Value::Command(c), _) if *c == command)));
        assert_eq!(o.idle_deadline(), None);
        assert_eq!(o.stats().idle_grace_learned, 1);
        assert_eq!(o.stats().idle_grace_wait_ns, 30_000);
        o.set_window(4, 2);
        grace_event(&mut o, at, Event::Wake);
        assert_eq!(o.idle_deadline(), Some(at + Duration::from_micros(50)));
        assert_eq!(o.stats().idle_grace_started, 2);
    }

    #[test]
    fn origin_counts_itself_and_distinct_acks_before_ready() {
        let (id, command) = spreader_test_batch(0);
        let mut o = spreader_test_orderer(5, 0);
        let mut peer = spreader_test_orderer(5, 1);
        assert_eq!(
            o.step(Event::Admit(command.clone())).unwrap(),
            [OrderEffect::Broadcast(PeerMessage::Request(
                command.clone()
            ))]
        );
        assert_eq!(o.stats().staged_batches, 1);
        assert_eq!(o.stats().pending_batches, 0);
        assert_eq!(
            remote(&mut peer, 0, PeerMessage::Request(command.clone())),
            [OrderEffect::Send(PeerId(0), PeerMessage::BatchAck(id))]
        );
        assert!(!launched(
            &remote(&mut o, 1, PeerMessage::BatchAck(id)),
            &command
        ));
        assert!(!launched(
            &remote(&mut o, 1, PeerMessage::BatchAck(id)),
            &command
        ));
        let old = BatchId {
            incarnation: RequestId {
                client: 0,
                sequence: 0,
            },
            ..id
        };
        assert!(remote(&mut o, 2, PeerMessage::BatchAck(old)).is_empty());
        assert_eq!(o.stats().spreader_acks, 1);
        let out = remote(&mut o, 2, PeerMessage::BatchAck(id));
        assert_eq!(
            out.first(),
            Some(&OrderEffect::Broadcast(PeerMessage::BatchReady(id)))
        );
        assert!(launched(&out, &command));
        assert!(remote(&mut o, 3, PeerMessage::BatchAck(id)).is_empty());
        assert_eq!(o.stats().spreader_acks, 2);
        assert_eq!(o.stats().spreader_released, 1);
        assert_eq!(o.stats().staged_batches, 0);
        assert!(launched(
            &remote(&mut peer, 0, PeerMessage::BatchReady(id)),
            &command
        ));
    }

    #[test]
    fn early_ready_fetches_payload_and_can_recover_after_origin_loss() {
        let (id, command) = spreader_test_batch(0);
        let mut holder = spreader_test_orderer(3, 1);
        let mut receiver = spreader_test_orderer(3, 2);
        remote(&mut holder, 0, PeerMessage::Request(command.clone()));
        assert_eq!(
            remote(&mut receiver, 0, PeerMessage::BatchReady(id)),
            [OrderEffect::Send(PeerId(0), PeerMessage::BatchFetch(id))]
        );
        assert!(remote(&mut receiver, 0, PeerMessage::BatchReady(id)).is_empty());
        assert_eq!(receiver.stats().pending_batches, 0);
        assert_eq!(receiver.stats().staged_batches, 1);
        // Replica zero stops after READY reaches the receiver, before it reaches the holder.
        assert!(
            receiver
                .step(Event::Tick)
                .unwrap()
                .contains(&OrderEffect::Send(PeerId(1), PeerMessage::BatchFetch(id)))
        );
        assert!(
            receiver
                .step(Event::Tick)
                .unwrap()
                .contains(&OrderEffect::Send(PeerId(0), PeerMessage::BatchFetch(id)))
        );
        assert_eq!(
            remote(&mut holder, 2, PeerMessage::BatchFetch(id)),
            [OrderEffect::Send(
                PeerId(2),
                PeerMessage::Request(command.clone())
            )]
        );
        assert!(launched(
            &remote(&mut receiver, 1, PeerMessage::Request(command.clone())),
            &command
        ));
        // The ready recipient can relay readiness using its full proposal.
        assert!(launched(
            &remote(
                &mut holder,
                2,
                PeerMessage::Consensus {
                    slot: Slot(0),
                    message: Message::Proposal(command.clone())
                }
            ),
            &command
        ));
        assert!(
            holder
                .step(Event::Tick)
                .unwrap()
                .contains(&OrderEffect::Broadcast(PeerMessage::BatchReady(id)))
        );
    }

    #[test]
    fn an_unready_lower_key_cannot_block_a_ready_batch() {
        let (_, earlier) = spreader_test_batch(0);
        let (key, later) = spreader_test_batch(1);
        let mut o = spreader_test_orderer(3, 1);
        assert!(!launched(
            &remote(&mut o, 0, PeerMessage::Request(earlier.clone())),
            &earlier
        ));
        assert!(!launched(
            &remote(&mut o, 0, PeerMessage::Request(later.clone())),
            &later
        ));
        assert!(launched(
            &remote(&mut o, 0, PeerMessage::BatchReady(key)),
            &later
        ));
        assert_eq!(o.stats().staged_batches, 1);
        assert_eq!(o.stats().pending_batches, 1);
    }

    #[test]
    fn installed_decisions_purge_staging_and_late_controls_cannot_resurrect_work() {
        let (id, command) = spreader_test_batch(0);
        let mut o = spreader_test_orderer(3, 2);
        remote(&mut o, 0, PeerMessage::BatchReady(id));
        remote(
            &mut o,
            1,
            PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(command.clone()),
            },
        );
        assert_eq!(o.log(), &[Value::Command(command.clone())]);
        assert_eq!(o.stats().staged_batches, 0);
        assert!(remote(&mut o, 0, PeerMessage::BatchReady(id)).is_empty());
        assert!(remote(&mut o, 1, PeerMessage::Request(command.clone())).is_empty());
        assert_eq!(o.stats().pending_batches, 0);
        assert_eq!(o.stats().spreader_fetches, 1);
        assert_eq!(o.stats().pending_batches_examined, 0);
    }

    #[test]
    fn retry_cursor_eventually_reaches_batches_beyond_first_page() {
        let mut o = spreader_test_orderer(3, 0);
        let batches: Vec<_> = (0..65).map(spreader_test_batch).collect();
        for (_, c) in &batches {
            o.step(Event::Admit(c.clone())).unwrap();
        }
        let seen = |effects: Vec<OrderEffect>| {
            effects
                .into_iter()
                .filter_map(|e| match e {
                    OrderEffect::Broadcast(PeerMessage::Request(c)) => Some(c.proxy_sequence),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            seen(o.step(Event::Tick).unwrap()),
            (0..32).collect::<Vec<_>>()
        );
        for sequence in 65..97 {
            let (_, c) = spreader_test_batch(sequence);
            o.step(Event::Admit(c.clone())).unwrap();
        }
        assert_eq!(
            seen(o.step(Event::Tick).unwrap()),
            (32..64).collect::<Vec<_>>()
        );
        assert_eq!(seen(o.step(Event::Tick).unwrap()), [64]);
        assert_eq!(
            seen(o.step(Event::Tick).unwrap()),
            (0..32).collect::<Vec<_>>()
        );
    }

    #[test]
    fn single_member_spreader_releases_with_its_retained_copy() {
        let (key, c) = spreader_test_batch(0);
        let mut o = spreader_test_orderer(1, 0);
        let out = o.step(Event::Admit(c.clone())).unwrap();
        assert!(out.contains(&OrderEffect::Broadcast(PeerMessage::BatchReady(key))));
        assert_eq!(o.log(), &[Value::Command(c)]);
        assert_eq!(o.stats().spreader_acks, 0);
    }

    #[test]
    fn stateless_lane_retires_only_the_exact_batch_and_never_scans() {
        let mut lane =
            Orderer::new_stateless(Config::new(3).unwrap(), PeerId(0), 1, Limits::default())
                .unwrap();
        lane.set_window(0, 0);
        let operation = put(1).operation;
        let id = BatchId {
            sequence: 0,
            proxy: 1,
            incarnation: RequestId {
                client: 4,
                sequence: 5,
            },
        };
        let newer = BatchId {
            incarnation: RequestId {
                client: 4,
                sequence: 6,
            },
            ..id
        };
        let a = batch::build_submission([operation].into_iter(), id).unwrap();
        let b = batch::build_submission([operation].into_iter(), newer).unwrap();
        let send = |lane: &mut Orderer, message| lane.step(Event::Peer(PeerId(1), message));
        send(&mut lane, PeerMessage::Request(a)).unwrap();
        send(&mut lane, PeerMessage::Request(b.clone())).unwrap();
        assert_eq!(lane.stats().pending_batches, 2);
        lane.set_window(3, 0);
        send(
            &mut lane,
            PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(b.clone()),
            },
        )
        .unwrap();
        assert_eq!(lane.pending.keys().copied().collect::<Vec<_>>(), [id]);
        send(&mut lane, PeerMessage::Request(b.clone())).unwrap();
        assert_eq!(lane.pending.keys().copied().collect::<Vec<_>>(), [id]);
        send(
            &mut lane,
            PeerMessage::Decision {
                slot: Slot(1),
                value: Value::Command(b.clone()),
            },
        )
        .unwrap();
        assert_eq!(lane.stats().new_requests, 1);
        assert_eq!(lane.stats().pending_batches_examined, 0);
        let mut conflict = b;
        conflict.key += 1;
        assert_eq!(
            send(
                &mut lane,
                PeerMessage::Decision {
                    slot: Slot(2),
                    value: Value::Command(conflict)
                }
            ),
            Err(Error::ConflictingOrder)
        );
    }

    #[test]
    fn a_cached_order_key_cannot_validate_a_different_payload() {
        let config = Config::new(3).unwrap();
        let good = batch::build(&[put(1)], PeerId(1), 0).unwrap();
        let conflict = batch::build(&[put(2)], PeerId(1), 0).unwrap();
        let malformed = Command {
            operation: 255,
            ..good.clone()
        };
        for (bad, expected) in [
            (malformed, Error::InvalidCommand),
            (conflict, Error::ConflictingOrder),
        ] {
            let mut o = Orderer::new(config, PeerId(0), 1, Limits::default()).unwrap();
            o.set_window(0, 0);
            o.step(Event::Peer(PeerId(1), PeerMessage::Request(good.clone())))
                .unwrap();
            assert_eq!(
                o.step(Event::Peer(PeerId(1), PeerMessage::Request(bad))),
                Err(expected)
            );
            assert_eq!(o.stats().batch_decode_reuses, 0);
        }
    }

    #[test]
    fn installed_exact_decision_skips_decode_but_conflicting_tail_does_not() {
        let config = Config::new(3).unwrap();
        let command = batch::build(&[put(1), put(2)], PeerId(1), 0).unwrap();
        for malformed in [false, true] {
            let mut o = Orderer::new(config, PeerId(0), 1, Limits::default()).unwrap();
            let decision = PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(command.clone()),
            };
            remote(&mut o, 1, decision.clone());
            let decodes = o.stats().batch_decodes;
            assert!(remote(&mut o, 2, decision.clone()).is_empty());
            assert_eq!(o.stats().batch_decodes, decodes);
            assert_eq!(o.stats().decision_decode_skips, 1);
            let mut bad = command.clone();
            let mut tail = bad.tail.as_slice().to_vec();
            if malformed {
                tail[0].operation = 255;
            } else {
                tail[0].value ^= 1;
            }
            bad.tail = crate::Tail::from_vec(tail).unwrap();
            assert_eq!(
                o.step(Event::Peer(
                    PeerId(2),
                    PeerMessage::Decision {
                        slot: Slot(0),
                        value: Value::Command(bad),
                    },
                )),
                Err(if malformed {
                    Error::InvalidCommand
                } else {
                    Error::ConflictingDecision
                })
            );
            assert_eq!(o.stats().decision_decode_skips, 1);
            assert_eq!(o.stats().batch_decodes, decodes + 1);
            assert_eq!(o.log(), &[Value::Command(command.clone())]);
        }
    }

    #[test]
    fn formerly_future_command_is_decoded_as_it_drains_without_pending_metadata() {
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(2, 0);
        let request = put(1);
        let command = batch::build(&[request], PeerId(1), 0).unwrap();
        let future = Event::Peer(
            PeerId(1),
            PeerMessage::Decision {
                slot: Slot(1),
                value: Value::Command(command.clone()),
            },
        );
        assert!(o.step(future).unwrap().is_empty());
        assert_eq!(o.stats().batch_decodes, 1);
        assert_eq!(o.stats().future_buffered, 1);
        let effects = o
            .step(Event::Peer(
                PeerId(1),
                PeerMessage::Decision {
                    slot: Slot(0),
                    value: Value::Empty,
                },
            ))
            .unwrap();
        assert!(effects.iter().any(|e| matches!(e,
            OrderEffect::Apply(Slot(1), Value::Command(c), batch)
                if *c == command && batch.as_slice() == [request]
        )));
        assert_eq!(o.stats().batch_decodes, 2);
        assert_eq!(o.stats().future_buffered, 0);
        assert_eq!(o.log(), &[Value::Empty, Value::Command(command.clone())]);
    }
    #[test]
    fn future_consensus_replays_all_phases_without_tick_in_both_modes() {
        for all in [false, true] {
            let config = Config::new(3).unwrap().with_all_members(all);
            let mut o = Orderer::new(config, PeerId(0), 1, Limits::default()).unwrap();
            o.set_window(0, 0);
            let command = batch::build(&[put(1)], PeerId(1), 0).unwrap();
            let value = Value::Command(command.clone());
            // Deliver phases out of order, including an exact retransmission.
            for message in [
                Message::Vote {
                    phase: Phase(0),
                    vote: crate::Vote::Known(value.clone()),
                },
                Message::State {
                    phase: Phase(0),
                    value: value.clone(),
                },
                Message::Proposal(command.clone()),
            ] {
                for sender in [1, 2, 1] {
                    assert!(
                        remote(
                            &mut o,
                            sender,
                            PeerMessage::Consensus {
                                slot: Slot(0),
                                message: message.clone(),
                            },
                        )
                        .is_empty()
                    );
                }
            }
            assert!(o.pending.is_empty());
            assert!(o.active.is_none());
            assert!(o.log().is_empty());
            assert_eq!(o.stats().future_consensus_buffered, 6);
            assert_eq!(o.stats().future_consensus_duplicates, 3);
            o.set_window(1, 0);
            let effects = o.step(Event::Wake).unwrap();
            assert_eq!(o.log(), std::slice::from_ref(&value));
            assert!(effects.iter().any(|e| matches!(
                e,
                OrderEffect::Apply(Slot(0), v, _) if *v == value
            )));
            assert_eq!(o.stats().local_decisions, 1);
            assert_eq!(o.stats().future_consensus_buffered, 0);
            assert_eq!(o.stats().future_consensus_replayed, 6);
            assert_eq!(o.stats().catchup_requests, 0);
        }
    }

    #[test]
    fn binary_future_consensus_and_catchup_are_byte_bounded() {
        use crate::payload::SharedPayload;
        use crate::request::BinaryOperation;

        let mut orderer =
            Orderer::new_stateless(Config::new(3).unwrap(), PeerId(0), 7, Limits::default())
                .unwrap();
        orderer.set_window(0, 0);
        let operations = [BinaryOperation::Put {
            key: vec![255, 0],
            value: vec![128; 1_400_000],
        }];
        let bytes = wire::encode_binary_submission(&operations).unwrap();
        let body = SharedPayload::from_vec(bytes, crate::binary::MAX_BATCH_BYTES).unwrap();
        let command = |slot| {
            batch::build_binary(
                body.share(),
                BatchId {
                    proxy: 1,
                    sequence: slot,
                    incarnation: RequestId {
                        client: 12,
                        sequence: 34,
                    },
                },
            )
        };

        for i in 0..3 {
            remote(
                &mut orderer,
                1,
                PeerMessage::Consensus {
                    slot: Slot(i),
                    message: Message::Proposal(command(i)),
                },
            );
        }
        let stats = orderer.stats();
        let frame = wire::consensus_len(&Message::Proposal(command(0))) + wire::PEER_PREFIX;
        assert_eq!(stats.future_consensus_dropped, 1);
        assert_eq!(stats.future_consensus_byte_drops, 1);
        assert_eq!(stats.future_consensus_count_drops, 0);
        assert_eq!(stats.future_consensus_buffered, 2);
        assert_eq!(stats.future_consensus_bytes, (2 * frame) as u64);
        assert_eq!(orderer.take_future_consensus(Slot(0)).len(), 1);
        assert_eq!(orderer.stats().future_consensus_bytes, frame as u64);

        orderer.set_window(4, 0);
        for i in 0..3 {
            remote(
                &mut orderer,
                1,
                PeerMessage::Decision {
                    slot: Slot(i),
                    value: Value::Command(command(i)),
                },
            );
        }
        assert_eq!(orderer.stats().future_consensus_bytes, 0);
        for (from, expected) in [(0, vec![0, 1]), (2, vec![2])] {
            let effects = remote(&mut orderer, 1, PeerMessage::CatchUp { from: Slot(from) });
            let slots: Vec<_> = effects
                .iter()
                .filter_map(|effect| match effect {
                    OrderEffect::Send(PeerId(1), PeerMessage::Decision { slot, .. }) => {
                        Some(slot.0)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(slots, expected);
        }
    }

    #[test]
    fn future_consensus_is_bounded_and_learned_slots_purge_it() {
        let limits = Limits {
            max_deferred: 1,
            ..Limits::default()
        };
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(0), 1, limits).unwrap();
        o.set_window(0, 0);
        let command = batch::build(&[put(1)], PeerId(1), 0).unwrap();
        let message = Message::Proposal(command.clone());
        for slot in [0, 0, 1] {
            assert!(
                remote(
                    &mut o,
                    1,
                    PeerMessage::Consensus {
                        slot: Slot(slot),
                        message: message.clone(),
                    },
                )
                .is_empty()
            );
        }
        assert_eq!(o.stats().future_consensus_buffered, 1);
        assert_eq!(o.stats().future_consensus_retained, 1);
        assert_eq!(o.stats().future_consensus_duplicates, 1);
        assert_eq!(o.stats().future_consensus_dropped, 1);
        remote(
            &mut o,
            1,
            PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Empty,
            },
        );
        o.set_window(1, 0);
        o.step(Event::Wake).unwrap();
        assert_eq!(o.log(), &[Value::Empty]);
        assert!(o.pending.is_empty());
        assert_eq!(o.stats().future_consensus_buffered, 0);
        assert_eq!(o.stats().future_consensus_superseded, 1);
        assert_eq!(o.stats().future_consensus_replayed, 0);
        assert!(!o.failed());
    }

    #[test]
    fn future_consensus_later_slot_cannot_influence_current_selection() {
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(1, 0);
        let earlier = batch::build(&[put(1)], PeerId(1), 1).unwrap();
        let later = batch::build(&[put(2)], PeerId(1), 0).unwrap();
        let future = PeerMessage::Consensus {
            slot: Slot(2),
            message: Message::Proposal(later.clone()),
        };
        assert!(remote(&mut o, 1, future).is_empty());
        assert!(o.pending.is_empty());
        let effects = remote(
            &mut o,
            1,
            PeerMessage::Consensus {
                slot: Slot(0),
                message: Message::Proposal(earlier.clone()),
            },
        );
        assert!(launched(&effects, &earlier));
        assert!(!launched(&effects, &later));
        remote(
            &mut o,
            1,
            PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(earlier.clone()),
            },
        );
        assert_eq!(o.stats().future_consensus_buffered, 1);
        o.set_window(3, 0);
        assert!(o.step(Event::Wake).unwrap().is_empty());
        assert!(o.pending.is_empty());
        remote(
            &mut o,
            1,
            PeerMessage::Decision {
                slot: Slot(1),
                value: Value::Empty,
            },
        );
        assert_eq!(o.next_slot(), Slot(2));
        assert_eq!(o.stats().future_consensus_buffered, 0);
        assert_eq!(o.stats().future_consensus_replayed, 1);
        assert_eq!(o.stats().future_consensus_superseded, 0);
        assert!(o.active.is_some());
        assert_eq!(o.pending.len(), 1);
    }

    #[test]
    fn future_consensus_rejects_invalid_sender_and_command() {
        let config = Config::new(3).unwrap();
        let mut o = Orderer::new(config, PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(0, 0);
        let command = batch::build(&[put(1)], PeerId(1), 0).unwrap();
        let event = PeerMessage::Consensus {
            slot: Slot(0),
            message: Message::Proposal(command.clone()),
        };
        assert_eq!(
            o.step(Event::Peer(PeerId(0), event)),
            Err(Error::InvalidPeer)
        );
        let mut o = Orderer::new(config, PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(0, 0);
        let invalid = batch::build(&[put(1)], PeerId(3), 0).unwrap();
        assert_eq!(
            o.step(Event::Peer(
                PeerId(1),
                PeerMessage::Consensus {
                    slot: Slot(0),
                    message: Message::Proposal(invalid),
                },
            )),
            Err(Error::InvalidCommand)
        );
        assert_eq!(o.stats().future_consensus_buffered, 0);
    }

    #[test]
    fn learns_far_future_beyond_active_window_and_drains_in_order() {
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(2, 0);
        for s in (1..300).rev() {
            let effects = o
                .step(Event::Peer(
                    PeerId(1),
                    PeerMessage::Decision {
                        slot: Slot(s),
                        value: Value::Empty,
                    },
                ))
                .unwrap();
            assert!(effects.is_empty());
        }
        assert_eq!(o.stats().future_buffered, 299);
        let effects = o
            .step(Event::Peer(
                PeerId(1),
                PeerMessage::Decision {
                    slot: Slot(0),
                    value: Value::Empty,
                },
            ))
            .unwrap();
        assert_eq!(o.next_slot(), Slot(2));
        assert_eq!(
            effects
                .iter()
                .filter(|e| matches!(e, OrderEffect::Apply(..)))
                .count(),
            2
        );
        o.set_window(300, 0);
        let effects = o.step(Event::Wake).unwrap();
        let slots: Vec<_> = effects
            .iter()
            .filter_map(|e| match e {
                OrderEffect::Apply(s, _, _) => Some(s.0),
                _ => None,
            })
            .collect();
        assert_eq!(slots, (2..300).collect::<Vec<_>>());
        assert_eq!(o.stats().future_buffered, 0);
        assert_eq!(o.next_slot(), Slot(300));
    }
    #[test]
    fn periodic_catchup_rotates_and_future_duplicates_do_not_request_pages() {
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(1), 1, Limits::default()).unwrap();
        o.set_window(2, 0);
        for _ in 0..100 {
            assert!(
                o.step(Event::Peer(
                    PeerId(0),
                    PeerMessage::Decision {
                        slot: Slot(100),
                        value: Value::Empty
                    }
                ))
                .unwrap()
                .is_empty()
            );
        }
        for peer in [2, 0, 2, 0] {
            let effects = o.step(Event::Tick).unwrap();
            assert!(
                matches!(effects.as_slice(), [OrderEffect::Send(p, PeerMessage::CatchUp { from: Slot(0) })] if p.0 == peer)
            );
        }
        assert_eq!(o.stats().catchup_requests, 4);
        assert_eq!(o.stats().future_buffered, 1);
    }
}
