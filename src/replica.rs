use crate::quorum::Collector;
use crate::rules::{
    Command, ExactEq, Resolution, StateResolution, Uniform, Value, Vote, resolve_states,
    resolve_votes, uniform,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct PeerId(pub u16);
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Slot(pub u64);
/// Zero-based phase, matching the V1 specification (paper starts at one).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Phase(pub u64);
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    Proposal(Command),
    State { phase: Phase, value: Value },
    Vote { phase: Phase, vote: Vote },
}
/// Sender is an authenticated transport identity, not a claim to trust from bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Envelope {
    pub slot: Slot,
    pub sender: PeerId,
    pub message: Message,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    /// Send to every other member, not to self (self has already been counted).
    Broadcast(Message),
    /// Host supplies the shared bit for this slot and phase.
    RequestCoin(Phase),
    /// Emitted exactly once, after which the core is terminal.
    Decide(Value),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    Accepted,
    Duplicate,
    Stale,
    Deferred,
    WrongSlot,
    InvalidSender,
    SelfMessage,
    Terminal,
}
#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use = "dispatch effects and retain deferred events"]
pub struct Step {
    pub status: Status,
    pub effects: Vec<Effect>,
}
impl Step {
    fn new(status: Status) -> Self {
        Self {
            status,
            effects: Vec::new(),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidMembership,
    InvalidLocalPeer,
    ConflictingDuplicate { sender: PeerId },
    ConflictingCandidates,
    ConflictingKnownVotes,
    InvalidQuorum,
    MissingCoinCandidate,
    PhaseExhausted,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

/// Static dense IDs [0,n); n must be positive odd. n=1 is useful for tests.
/// The default is exact q=n-f=(n+1)/2. An experimental all-member
/// mode deliberately gives up progress after a member stops responding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    n: u16,
    all_members: bool,
}
impl Config {
    pub fn new(n: u16) -> Result<Self, Error> {
        if n == 0 || n.is_multiple_of(2) {
            return Err(Error::InvalidMembership);
        }
        Ok(Self {
            n,
            all_members: false,
        })
    }
    pub fn replicas(self) -> u16 {
        self.n
    }
    pub fn quorum(self) -> usize {
        usize::from(self.n).div_ceil(2)
    }
    /// Fault-free benchmark mode: require every member in each Weak-MVC row.
    /// Does not alter the majority used by the separate batch spreader.
    pub fn with_all_members(mut self, enabled: bool) -> Self {
        self.all_members = enabled;
        self
    }
    fn mvc_quorum(self) -> usize {
        if self.all_members {
            usize::from(self.n)
        } else {
            self.quorum()
        }
    }
    fn contains(self, peer: PeerId) -> bool {
        peer.0 < self.n
    }
    fn collector<T: ExactEq>(self, id: PeerId, own: T) -> Result<Collector<T>, Error> {
        Collector::new(usize::from(self.n), self.mvc_quorum(), id, own)
    }
}

#[derive(Debug)]
enum Stage {
    Proposals(Collector<Command>),
    States(Collector<Value>),
    Votes {
        received: Collector<Vote>,
        candidate: Option<Command>,
    },
    Coin {
        candidate: Command,
    },
    Decided(Value),
    Failed,
}
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
enum Action {
    State(Value),
    Vote {
        vote: Vote,
        candidate: Option<Command>,
    },
    Advance(Value),
    Coin(Command),
    Decide(Value),
}

/// Mutable protocol state is exclusively owned. No locks, threads, I/O,
/// clock, random generator, application code, or hidden message buffering.
#[derive(Debug)]
pub struct Replica {
    config: Config,
    id: PeerId,
    slot: Slot,
    phase: Phase,
    stage: Stage,
}

impl Replica {
    /// Start a fresh slot. Dispatch all returned effects in order.
    pub fn new(
        config: Config,
        id: PeerId,
        slot: Slot,
        proposal: Command,
    ) -> Result<(Self, Step), Error> {
        if !config.contains(id) {
            return Err(Error::InvalidLocalPeer);
        }
        let mut this = Self {
            config,
            id,
            slot,
            phase: Phase(0),
            stage: Stage::Proposals(config.collector(id, proposal.clone())?),
        };
        let mut step = Step::new(Status::Accepted);
        step.effects
            .push(Effect::Broadcast(Message::Proposal(proposal)));
        this.drive(&mut step)?;
        Ok((this, step))
    }

    pub fn id(&self) -> PeerId {
        self.id
    }
    pub fn slot(&self) -> Slot {
        self.slot
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn decision(&self) -> Option<Value> {
        match &self.stage {
            Stage::Decided(value) => Some(value.clone()),
            _ => None,
        }
    }
    pub fn is_terminal(&self) -> bool {
        matches!(self.stage, Stage::Decided(_) | Stage::Failed)
    }

    /// A deferred event was not consumed: caller must retain/retry it when
    /// the local stage changes. Stale/duplicate events need not be retried.
    pub fn receive(&mut self, envelope: Envelope) -> Result<Step, Error> {
        if envelope.slot != self.slot {
            return Ok(Step::new(Status::WrongSlot));
        }
        if !self.config.contains(envelope.sender) {
            return Ok(Step::new(Status::InvalidSender));
        }
        if self.is_terminal() {
            return Ok(Step::new(Status::Terminal));
        }
        if envelope.sender == self.id {
            return Ok(Step::new(Status::SelfMessage));
        }

        let sender = envelope.sender;
        let result = match (&mut self.stage, envelope.message) {
            (Stage::Proposals(r), Message::Proposal(v)) => r.insert(sender, v),
            (Stage::Proposals(_), _) => return Ok(Step::new(Status::Deferred)),
            (_, Message::Proposal(_)) => return Ok(Step::new(Status::Stale)),
            (Stage::States(r), Message::State { phase, value }) if phase == self.phase => {
                r.insert(sender, value)
            }
            (Stage::Votes { received, .. }, Message::Vote { phase, vote })
                if phase == self.phase =>
            {
                received.insert(sender, vote)
            }
            (Stage::States(_), Message::Vote { phase, .. }) if phase == self.phase => {
                return Ok(Step::new(Status::Deferred));
            }
            (_, Message::State { phase, .. } | Message::Vote { phase, .. }) => {
                return Ok(Step::new(if phase > self.phase {
                    Status::Deferred
                } else {
                    Status::Stale
                }));
            }
        };
        let inserted = match result {
            Ok(inserted) => inserted,
            Err(err) => {
                self.stage = Stage::Failed;
                return Err(err);
            }
        };
        if !inserted {
            return Ok(Step::new(Status::Duplicate));
        }
        let mut step = Step::new(Status::Accepted);
        self.drive(&mut step)?;
        Ok(step)
    }

    /// Deliver the shared coin result only after RequestCoin for this phase.
    /// Duplicate/stale results do not advance twice.
    pub fn coin(&mut self, phase: Phase, bit: bool) -> Result<Step, Error> {
        if self.is_terminal() {
            return Ok(Step::new(Status::Terminal));
        }
        if phase < self.phase {
            return Ok(Step::new(Status::Stale));
        }
        if phase > self.phase {
            return Ok(Step::new(Status::Deferred));
        }
        let Stage::Coin { candidate } = &self.stage else {
            return Ok(Step::new(Status::Deferred));
        };
        let mut step = Step::new(Status::Accepted);
        let value = if bit {
            Value::Command(candidate.clone())
        } else {
            Value::Empty
        };
        self.advance(value, &mut step)?;
        self.drive(&mut step)?;
        Ok(step)
    }

    fn start_state(&mut self, value: Value, step: &mut Step) -> Result<(), Error> {
        let received = self
            .config
            .collector(self.id, value.clone())
            .inspect_err(|_| {
                self.stage = Stage::Failed;
            })?;
        self.stage = Stage::States(received);
        step.effects.push(Effect::Broadcast(Message::State {
            phase: self.phase,
            value,
        }));
        Ok(())
    }

    fn advance(&mut self, value: Value, step: &mut Step) -> Result<(), Error> {
        let Some(next) = self.phase.0.checked_add(1) else {
            self.stage = Stage::Failed;
            return Err(Error::PhaseExhausted);
        };
        self.phase = Phase(next);
        self.start_state(value, step)
    }

    /// Drain immediately enabled local actions. A one-node deployment can
    /// complete without a network event; for n>=3 each new collector waits.
    fn drive(&mut self, step: &mut Step) -> Result<(), Error> {
        loop {
            let action = match self.enabled_action() {
                Ok(Some(action)) => action,
                Ok(None) => return Ok(()),
                Err(err) => {
                    self.stage = Stage::Failed;
                    return Err(err);
                }
            };
            match action {
                Action::State(value) => self.start_state(value, step)?,
                Action::Vote { vote, candidate } => {
                    self.stage = Stage::Votes {
                        received: self.config.collector(self.id, vote.clone()).inspect_err(
                            |_| {
                                self.stage = Stage::Failed;
                            },
                        )?,
                        candidate,
                    };
                    step.effects.push(Effect::Broadcast(Message::Vote {
                        phase: self.phase,
                        vote,
                    }));
                }
                Action::Advance(value) => self.advance(value, step)?,
                Action::Coin(candidate) => {
                    self.stage = Stage::Coin { candidate };
                    step.effects.push(Effect::RequestCoin(self.phase));
                }
                Action::Decide(value) => {
                    self.stage = Stage::Decided(value.clone());
                    step.effects.push(Effect::Decide(value));
                    return Ok(());
                }
            }
        }
    }

    fn enabled_action(&self) -> Result<Option<Action>, Error> {
        let action = match &self.stage {
            Stage::Proposals(r) if r.ready() => {
                match uniform(r.entries(), self.config.mvc_quorum()) {
                    Uniform::Unanimous(command) => Action::State(Value::Command(command)),
                    Uniform::Mixed => Action::State(Value::Empty),
                    Uniform::InvalidQuorum => return Err(Error::InvalidQuorum),
                }
            }
            Stage::States(r) if r.ready() => {
                match resolve_states(r.entries(), self.config.mvc_quorum()) {
                    StateResolution::Vote { vote, candidate } => Action::Vote { vote, candidate },
                    StateResolution::Conflict => return Err(Error::ConflictingCandidates),
                    StateResolution::InvalidQuorum => return Err(Error::InvalidQuorum),
                }
            }
            Stage::Votes {
                received,
                candidate,
            } if received.ready() => {
                match resolve_votes(received.entries(), self.config.mvc_quorum()) {
                    Resolution::Decide(value) => Action::Decide(value),
                    Resolution::Advance(value) => Action::Advance(value),
                    Resolution::AllUnknown => {
                        Action::Coin(candidate.clone().ok_or(Error::MissingCoinCandidate)?)
                    }
                    Resolution::Conflict => return Err(Error::ConflictingKnownVotes),
                    Resolution::InvalidQuorum => return Err(Error::InvalidQuorum),
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(action))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_members_waits_for_distinct_third_sender_in_every_stage() {
        let c = Command::sample(1);
        let value = Value::Command(c.clone());
        let config = Config::new(3).unwrap().with_all_members(true);
        assert_eq!(config.quorum(), 2);
        assert_eq!(config.mvc_quorum(), 3);
        let (mut replica, start) = Replica::new(config, PeerId(0), Slot(0), c.clone()).unwrap();
        assert_eq!(
            start.effects,
            vec![Effect::Broadcast(Message::Proposal(c.clone()))]
        );
        let mut deliver = |sender, message| {
            replica
                .receive(Envelope {
                    slot: Slot(0),
                    sender: PeerId(sender),
                    message,
                })
                .unwrap()
        };
        for (message, expected) in [
            (
                Message::Proposal(c.clone()),
                Effect::Broadcast(Message::State {
                    phase: Phase(0),
                    value: value.clone(),
                }),
            ),
            (
                Message::State {
                    phase: Phase(0),
                    value: value.clone(),
                },
                Effect::Broadcast(Message::Vote {
                    phase: Phase(0),
                    vote: Vote::Known(value.clone()),
                }),
            ),
            (
                Message::Vote {
                    phase: Phase(0),
                    vote: Vote::Known(value.clone()),
                },
                Effect::Decide(value.clone()),
            ),
        ] {
            assert!(deliver(1, message.clone()).effects.is_empty());
            assert_eq!(deliver(1, message.clone()).status, Status::Duplicate);
            assert_eq!(deliver(2, message).effects, vec![expected]);
        }
        assert_eq!(replica.decision(), Some(value));
    }

    #[test]
    fn phase_counter_exhaustion_fails_closed() {
        // Directly construct the boundary state; reaching it by execution
        // would require u64::MAX phases.
        let (mut replica, _) = Replica::new(
            Config::new(3).unwrap(),
            PeerId(0),
            Slot(0),
            Command::sample(1),
        )
        .unwrap();
        replica.phase = Phase(u64::MAX);
        replica.stage = Stage::Coin {
            candidate: Command::sample(1),
        };
        assert_eq!(
            replica.coin(Phase(u64::MAX), true),
            Err(Error::PhaseExhausted)
        );
        assert!(replica.is_terminal());
        assert_eq!(replica.decision(), None);
    }
}
