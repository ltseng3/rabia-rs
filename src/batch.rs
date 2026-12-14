//! Bounded immutable inline batches. The proxy assigns one ordering key
//! to the entire batch. Every replica proposes the exact same batch bytes.
use crate::batch_apply::OrderedMachine;
use crate::kv::{Operation, Request, RequestId, Response};
use crate::ledger::{command_from, first_request_of, request_of};
use crate::rules::MAX_BATCH_TAIL;
use crate::{BatchItem, Command, MAX_BATCH, PeerId, Value};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchError {
    Invalid,
    WrongSlot,
}

/// Sequence comes first to preserve the lane's proposal ordering.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct BatchId {
    pub(crate) sequence: u64,
    pub(crate) proxy: u16,
    pub(crate) incarnation: RequestId,
}

impl BatchId {
    pub(crate) fn of(command: Command) -> Self {
        Self {
            sequence: command.proxy_sequence,
            proxy: command.proxy,
            incarnation: RequestId {
                client: command.client,
                sequence: command.sequence,
            },
        }
    }
}

pub fn build(requests: &[Request], proxy: PeerId, sequence: u64) -> Option<Command> {
    build_requests(requests.iter().copied(), proxy, sequence)
}

pub(crate) fn build_submission(
    operations: impl ExactSizeIterator<Item = Operation>,
    id: BatchId,
) -> Option<Command> {
    // Preserve the inline command layout. The identity fields carry the
    // origin incarnation; an operation's identity within a batch is its offset.
    build_requests(
        operations.map(|operation| Request {
            id: id.incarnation,
            operation,
        }),
        PeerId(id.proxy),
        id.sequence,
    )
}

fn build_requests(
    mut requests: impl ExactSizeIterator<Item = Request>,
    proxy: PeerId,
    sequence: u64,
) -> Option<Command> {
    if requests.len() > MAX_BATCH {
        return None;
    }
    let mut c = command_from(requests.next()?, proxy.0, sequence);
    for (i, r) in requests.enumerate() {
        let e = command_from(r, proxy.0, sequence);
        c.tail[i] = Some(BatchItem {
            client: e.client,
            sequence: e.sequence,
            operation: e.operation,
            key: e.key,
            value: e.value,
        });
    }
    Some(c)
}
/// Validate the entire batch before applying anything. All padding must be
/// canonical. Repeated request IDs are allowed and resolved by Machine.
pub fn requests(c: Command) -> Option<Vec<Request>> {
    let mut out = Vec::with_capacity(MAX_BATCH);
    out.push(first_request_of(c)?);
    let mut ended = false;
    for entry in c.tail {
        match entry {
            None => ended = true,
            Some(e) if !ended => {
                let singleton = Command {
                    client: e.client,
                    sequence: e.sequence,
                    operation: e.operation,
                    key: e.key,
                    value: e.value,
                    tail: [None; MAX_BATCH_TAIL],
                    ..c
                };
                out.push(request_of(singleton)?);
            }
            Some(_) => return None,
        }
    }
    Some(out)
}
pub fn len(c: &Command) -> usize {
    1 + c.tail.iter().take_while(|e| e.is_some()).count()
}

/// Local projection of a validated command, shared only while work is live.
/// Empty slots carry no allocation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct DecodedBatch(Option<Arc<Vec<Request>>>);

impl DecodedBatch {
    pub(crate) fn decode(command: Command) -> Option<Self> {
        requests(command).map(|requests| Self(Some(Arc::new(requests))))
    }

    pub(crate) fn as_slice(&self) -> &[Request] {
        self.0.as_deref().map_or(&[], Vec::as_slice)
    }
}

/// Experimental batch-level composition. The actual per-request Machine
/// is verified; this wrapper's batch-level refinement remains open.
#[derive(Default)]
pub struct BatchLedger {
    log: Vec<Value>,
    machine: OrderedMachine,
}
impl BatchLedger {
    pub fn entries(&self) -> &[Value] {
        &self.log
    }
    pub fn len(&self) -> usize {
        self.log.len()
    }
    pub fn is_empty(&self) -> bool {
        self.log.is_empty()
    }
    pub fn get(&self, key: u32) -> Option<u64> {
        self.machine.get(key)
    }
    pub fn completed(&self, r: Request) -> Option<Response> {
        self.machine.completed(r)
    }
    pub fn completed_count(&self) -> usize {
        self.machine.completed_count()
    }
    pub fn has_completed(&self, id: RequestId) -> bool {
        self.machine.has_completed(id)
    }
    pub fn commit(
        &mut self,
        slot: u64,
        value: Value,
    ) -> Result<Vec<(RequestId, Response)>, BatchError> {
        if slot != self.machine.next() {
            return Err(BatchError::WrongSlot);
        }
        let requests = match value {
            Value::Empty => Vec::new(),
            Value::Command(c) => requests(c).ok_or(BatchError::Invalid)?,
        };
        self.commit_decoded(slot, value, &requests)
    }

    /// The ordering adapter pairs this slice with the original decided value.
    pub(crate) fn commit_decoded(
        &mut self,
        slot: u64,
        value: Value,
        requests: &[Request],
    ) -> Result<Vec<(RequestId, Response)>, BatchError> {
        let replies = self
            .machine
            .apply(slot, requests)
            .ok_or(BatchError::WrongSlot)?;
        self.log.push(value);
        Ok(replies)
    }
}
