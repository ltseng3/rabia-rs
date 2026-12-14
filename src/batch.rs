//! Bounded immutable inline batches. The proxy assigns one ordering key
//! to the entire batch. Every replica proposes the exact same batch bytes.
use crate::kv::{Machine, Request, RequestId, Response};
use crate::ledger::{command_from, first_request_of, request_of};
use crate::rules::MAX_BATCH_TAIL;
use crate::{BatchItem, Command, MAX_BATCH, PeerId, Value};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchError {
    Invalid,
    WrongSlot,
}
pub fn build(requests: &[Request], proxy: PeerId, sequence: u64) -> Option<Command> {
    if requests.is_empty() || requests.len() > MAX_BATCH {
        return None;
    }
    let mut c = command_from(requests[0], proxy.0, sequence);
    for (i, &r) in requests[1..].iter().enumerate() {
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
    machine: Machine,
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
        if slot != self.log.len() as u64 {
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
        if slot != self.log.len() as u64 {
            return Err(BatchError::WrongSlot);
        }
        let replies = crate::batch_apply::execute_requests(&mut self.machine, requests);
        self.log.push(value);
        Ok(replies)
    }
}
