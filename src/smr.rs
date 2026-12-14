//! Single-owner, sans-I/O, one-active-slot SMR prototype.
//! This module is tested but NOT yet mechanically refined to the V2 theorem.
//! Peer messages must have authentic origin; process restart is forbidden.
use crate::batch::{self, BatchId, BatchLedger, DecodedBatch};
use crate::decided_log::DecidedLog;
use crate::request::{Request, RequestId, Response};
use crate::sparse_decisions::{Learn, SparseDecisions};
use crate::{
    Command, Config, Effect as CoreEffect, Envelope, MAX_BATCH, Message, PeerId, Phase, Replica,
    Slot, Status, Value,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerMessage {
    Request(Command),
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

/// The ordering owner has no KV state or application response cache.
pub(crate) struct Orderer {
    config: Config,
    id: PeerId,
    seed: u64,
    limits: Limits,
    proxy_seq: u64,
    pending: BTreeMap<BatchId, PendingBatch>,
    known: BTreeMap<BatchId, KnownBatch>,
    log: DecidedLog,
    // The standalone Engine retains the logical-request contract.
    ordered: Option<BTreeSet<RequestId>>,
    batch_size: usize,
    stats: Stats,
    active: Option<Replica>,
    sent: Vec<Message>,
    deferred: Vec<(PeerId, Slot, Message)>,
    future: SparseDecisions,
    recovery_peer: u16,
    failed: bool,
    lane: u16,
    lanes: u16,
    ceiling: u64,
    demand: u64,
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
    pub pending_batches: u64,
    pub catchup_requests: u64,
    pub catchup_decisions: u64,
    pub idle: u64,
    pub batch_decodes: u64,
    pub batch_decode_reuses: u64,
    pub pending_batches_examined: u64,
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
    pub(crate) fn set_window(&mut self, ceiling: u64, demand: u64) {
        self.ceiling = ceiling;
        self.demand = demand;
    }
    fn idle(&self, c: Command) -> bool {
        self.lanes > 1 && crate::pipeline::is_idle(c, self.lane)
    }
    pub fn stats(&self) -> Stats {
        Stats {
            future_buffered: self.future.len() as u64,
            pending_batches: self.pending.len() as u64,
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
            known: BTreeMap::new(),
            log: DecidedLog::new(),
            ordered: Some(BTreeSet::new()),
            batch_size: 1,
            stats: Stats::default(),
            active: None,
            sent: Vec::new(),
            deferred: Vec::new(),
            future: SparseDecisions::new(limits.max_log as u64),
            recovery_peer: (id.0 + 1) % config.replicas(),
            failed: false,
            lane: 0,
            lanes: 1,
            ceiling: u64::MAX,
            demand: 0,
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
        if self.failed {
            return Err(Error::Failed);
        }
        let mut out = Vec::new();
        if let Err(e) = self
            .handle(event, &mut out)
            .and_then(|_| self.pump(&mut out))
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

    fn batch_key(&self, c: Command) -> BatchId {
        let mut key = BatchId::of(c);
        if self.ordered.is_some() {
            key.incarnation = RequestId {
                client: 0,
                sequence: 0,
            };
        }
        key
    }

    fn validate(&mut self, c: Command) -> Result<DecodedBatch, Error> {
        if self.idle(c) {
            return Ok(DecodedBatch::default());
        }
        if c.proxy >= self.config.replicas()
            || crate::pipeline::partition(c.proxy_sequence, c.proxy, self.lanes) != self.lane
        {
            return Err(Error::InvalidCommand);
        }
        let key = self.batch_key(c);
        if let Some(pending) = self.pending.get(&key)
            && pending.command == c
        {
            self.stats.batch_decode_reuses = self.stats.batch_decode_reuses.saturating_add(1);
            return Ok(pending.decoded.clone());
        }
        self.stats.batch_decodes = self.stats.batch_decodes.saturating_add(1);
        let decoded = DecodedBatch::decode(c).ok_or(Error::InvalidCommand)?;
        if self.ordered.is_none() && decoded.as_slice().iter().any(|r| r.id != key.incarnation) {
            return Err(Error::InvalidCommand);
        }
        Ok(decoded)
    }
    fn decode_value(&mut self, value: Value) -> Result<DecodedBatch, Error> {
        match value {
            Value::Empty => Ok(DecodedBatch::default()),
            Value::Command(c) => self.validate(c),
        }
    }
    fn remember(&mut self, c: Command) -> Result<(), Error> {
        let decoded = self.validate(c)?;
        self.remember_validated(c, decoded)
    }
    fn remember_validated(&mut self, c: Command, decoded: DecodedBatch) -> Result<(), Error> {
        if decoded.as_slice().is_empty() {
            return Ok(());
        }
        let key = self.batch_key(c);
        let cap = self.limits.max_log.saturating_add(self.limits.max_pending);
        let at_capacity = self.known.len() >= cap;
        let known = match self.known.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => {
                if entry.get().command != c {
                    return Err(Error::ConflictingOrder);
                }
                entry.into_mut()
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                if at_capacity {
                    return Err(Error::Capacity);
                }
                entry.insert(KnownBatch {
                    command: c,
                    installed: false,
                })
            }
        };
        let needed = match &self.ordered {
            Some(ordered) => decoded.as_slice().iter().any(|r| !ordered.contains(&r.id)),
            None => !known.installed,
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
    fn handle(&mut self, event: Event, out: &mut Vec<OrderEffect>) -> Result<(), Error> {
        match event {
            Event::Wake => {}
            Event::Admit(c) => {
                if c.proxy != self.id.0 || self.idle(c) {
                    return Err(Error::InvalidCommand);
                }
                self.remember(c)?;
                out.push(OrderEffect::Broadcast(PeerMessage::Request(c)));
            }
            Event::Client(r) => self.admit_group(vec![r], out)?,
            Event::ClientBatch(requests) => self.admit_group(requests, out)?,
            Event::Peer(sender, m) => {
                if sender.0 >= self.config.replicas() || sender == self.id {
                    return Err(Error::InvalidPeer);
                }
                match m {
                    PeerMessage::Request(c) => {
                        if self.idle(c) {
                            return Err(Error::InvalidCommand);
                        }
                        self.remember(c)?;
                    }
                    PeerMessage::Consensus { slot, message } => {
                        if slot.0 >= self.ceiling {
                            return Ok(());
                        }
                        match message {
                            Message::Proposal(c) if slot.0 >= self.next_slot().0 => {
                                self.remember(c)?;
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
                                    value: self.log.as_slice()[slot.0 as usize],
                                },
                            ));
                        } else {
                            if slot == self.next_slot()
                                && self.active.is_none()
                                && let Message::Proposal(c) = message
                            {
                                // Idle join: a real peer proposal can supply the
                                // command even if already executed (dedup no-op).
                                self.start(Some(c), out)?;
                            }
                            if !self.deferred.contains(&(sender, slot, message)) {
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
                        let decoded = self.decode_value(value)?;
                        if slot.0 < self.next_slot().0 {
                            if self.log.as_slice()[slot.0 as usize] != value {
                                return Err(Error::ConflictingDecision);
                            }
                        } else if slot == self.next_slot() && slot.0 < self.ceiling {
                            self.finish(value, Some(decoded), true, out)?;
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
                            for (i, &value) in
                                self.log.as_slice().iter().enumerate().skip(start).take(256)
                            {
                                self.stats.catchup_decisions =
                                    self.stats.catchup_decisions.saturating_add(1);
                                out.push(OrderEffect::Send(
                                    sender,
                                    PeerMessage::Decision {
                                        slot: Slot(i as u64),
                                        value,
                                    },
                                ));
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
                for &message in &self.sent {
                    out.push(OrderEffect::Broadcast(PeerMessage::Consensus {
                        slot,
                        message,
                    }));
                }
                // Re-disseminate a bounded prefix of pending requests.
                for pending in self.pending.values().take(32) {
                    out.push(OrderEffect::Broadcast(PeerMessage::Request(
                        pending.command,
                    )));
                }
            }
        }
        Ok(())
    }
    fn admit_group(
        &mut self,
        requests: Vec<Request>,
        out: &mut Vec<OrderEffect>,
    ) -> Result<(), Error> {
        if requests.is_empty() || requests.len() > 64 {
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
            self.remember(c)?;
            out.push(OrderEffect::Broadcast(PeerMessage::Request(c)));
        }
        Ok(())
    }
    fn start(
        &mut self,
        fallback: Option<Command>,
        out: &mut Vec<OrderEffect>,
    ) -> Result<(), Error> {
        if self.active.is_some() || self.next_slot().0 >= self.ceiling {
            return Ok(());
        }
        let idle = if self.lanes > 1 && self.next_slot().0 < self.demand {
            Some(crate::pipeline::idle_command(self.lane))
        } else {
            None
        };
        if let Some(c) = self
            .pending
            .first_key_value()
            .map(|(_, v)| v.command)
            .or(fallback)
            .or(idle)
        {
            if self.log.len() >= self.limits.max_log {
                return Err(Error::Capacity);
            }
            let slot = self.next_slot();
            let (r, step) = Replica::new(self.config, self.id, slot, c)?;
            self.active = Some(r);
            self.core_effects(slot, step.effects, out)?;
        }
        Ok(())
    }
    fn core_effects(
        &mut self,
        slot: Slot,
        effects: Vec<CoreEffect>,
        out: &mut Vec<OrderEffect>,
    ) -> Result<(), Error> {
        // A one-node instance may emit several effects in one call.
        let mut work: std::collections::VecDeque<_> = effects.into();
        while let Some(e) = work.pop_front() {
            match e {
                CoreEffect::Broadcast(message) => {
                    if self.sent.len() >= self.limits.max_deferred {
                        return Err(Error::Capacity);
                    }
                    self.sent.push(message);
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
                    self.finish(value, None, false, out)?;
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
            None => self.decode_value(value)?,
        };
        let requests = decoded.as_slice();
        if let Value::Command(c) = value {
            self.remember_validated(c, decoded.clone())?;
        }
        if requests.is_empty() {
            self.stats.empty = self.stats.empty.saturating_add(1);
            if matches!(value, Value::Command(_)) {
                self.stats.idle = self.stats.idle.saturating_add(1);
            }
        } else {
            self.stats.nonempty = self.stats.nonempty.saturating_add(1);
            self.stats.batch_entries = self
                .stats
                .batch_entries
                .saturating_add(requests.len() as u64);
        }
        if !self.log.append(slot.0, value) {
            return Err(Error::ConflictingDecision);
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
        } else if let Value::Command(c) = value
            && !requests.is_empty()
        {
            let key = BatchId::of(c);
            let known = self.known.get_mut(&key).ok_or(Error::ConflictingOrder)?;
            if !known.installed {
                self.stats.new_requests = self
                    .stats
                    .new_requests
                    .saturating_add(requests.len() as u64);
                known.installed = true;
            }
            self.pending.remove(&key);
        }
        out.push(OrderEffect::Apply(slot, value, decoded));
        self.active = None;
        self.sent.clear();
        self.deferred.retain(|(_, s, _)| s.0 > slot.0);
        out.push(OrderEffect::Broadcast(PeerMessage::Decision {
            slot,
            value,
        }));
        Ok(())
    }
    fn pump(&mut self, out: &mut Vec<OrderEffect>) -> Result<(), Error> {
        // Iterate while progress is made; never spin on a future-phase event.
        loop {
            if self.next_slot().0 >= self.ceiling {
                return Ok(());
            }
            if let Some(v) = self.future.take(self.next_slot().0) {
                self.finish(v, None, true, out)?;
                continue;
            }
            if self.active.is_none() {
                let fallback = self.deferred.iter().find_map(|(_, s, m)| {
                    if *s == self.next_slot()
                        && let Message::Proposal(c) = m
                    {
                        Some(*c)
                    } else {
                        None
                    }
                });
                let before = self.next_slot();
                self.start(fallback, out)?;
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
                let (sender, s, message) = self.deferred[i];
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
                self.core_effects(slot, step.effects, out)?;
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

    #[test]
    fn overlapping_pending_batches_reuse_decodes_and_retire_only_when_covered() {
        let mut o = Orderer::new(Config::new(3).unwrap(), PeerId(0), 1, Limits::default()).unwrap();
        o.set_window(0, 0);
        let (a, b, c, d) = (put(1), put(2), put(3), put(4));
        let covered = batch::build(&[a], PeerId(1), 0).unwrap();
        let overlapping = batch::build(&[a, b], PeerId(1), 1).unwrap();
        let unrelated = batch::build(&[d], PeerId(1), 2).unwrap();
        for command in [covered, overlapping, unrelated] {
            o.step(Event::Peer(PeerId(1), PeerMessage::Request(command)))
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
                    value: Value::Command(installed),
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
                    value: Value::Command(overlapping),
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
        send(&mut lane, PeerMessage::Request(b)).unwrap();
        assert_eq!(lane.stats().pending_batches, 2);
        lane.set_window(3, 0);
        send(
            &mut lane,
            PeerMessage::Decision {
                slot: Slot(0),
                value: Value::Command(b),
            },
        )
        .unwrap();
        assert_eq!(lane.pending.keys().copied().collect::<Vec<_>>(), [id]);
        send(&mut lane, PeerMessage::Request(b)).unwrap();
        assert_eq!(lane.pending.keys().copied().collect::<Vec<_>>(), [id]);
        send(
            &mut lane,
            PeerMessage::Decision {
                slot: Slot(1),
                value: Value::Command(b),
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
            ..good
        };
        for (bad, expected) in [
            (malformed, Error::InvalidCommand),
            (conflict, Error::ConflictingOrder),
        ] {
            let mut o = Orderer::new(config, PeerId(0), 1, Limits::default()).unwrap();
            o.set_window(0, 0);
            o.step(Event::Peer(PeerId(1), PeerMessage::Request(good)))
                .unwrap();
            assert_eq!(
                o.step(Event::Peer(PeerId(1), PeerMessage::Request(bad))),
                Err(expected)
            );
            assert_eq!(o.stats().batch_decode_reuses, 0);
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
                value: Value::Command(command),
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
        assert_eq!(o.log(), &[Value::Empty, Value::Command(command)]);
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
