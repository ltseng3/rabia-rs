//! Bounded immutable inline batches. The proxy assigns one ordering key
//! to the entire batch. Every replica proposes the exact same batch bytes.
use crate::batch_apply::OrderedMachine;
use crate::kv::{Operation, Request, RequestId, Response};
use crate::ledger::{batch_item_from, command_from, request_from_fields};
use crate::{Command, MAX_BATCH, PeerId, Value};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchError {
    Invalid,
    WrongSlot,
}

/// Sequence comes first to preserve the lane's proposal ordering.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct BatchId {
    pub(crate) sequence: u64,
    pub(crate) proxy: u16,
    pub(crate) incarnation: RequestId,
}

impl BatchId {
    pub(crate) fn of(command: &Command) -> Self {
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
        c.tail[i] = Some(batch_item_from(r));
    }
    Some(c)
}
// One canonical-tail walk for validation and materialization. No singleton
// Command construction and no per-item scan of a full padding array.
fn visit_tail(c: &Command, mut visit: impl FnMut(Request)) -> Option<()> {
    let mut ended = false;
    for entry in &c.tail {
        match entry {
            None => ended = true,
            Some(e) if !ended => {
                visit(request_from_fields(
                    e.client,
                    e.sequence,
                    e.operation,
                    e.key,
                    e.value,
                )?);
            }
            Some(_) => return None,
        }
    }
    Some(())
}

// The wire reader already validates the head while reading it. It needs
// canonical tail validation, not a heap-allocated Vec it will discard.
pub(crate) fn validate_tail(c: &Command) -> Option<()> {
    visit_tail(c, |_| {})
}

fn requests_ref(c: &Command) -> Option<Vec<Request>> {
    let head = request_from_fields(c.client, c.sequence, c.operation, c.key, c.value)?;
    let mut out = Vec::with_capacity(len(c));
    out.push(head);
    visit_tail(c, |request| out.push(request))?;
    Some(out)
}

/// Validate the entire batch before applying anything. All padding must be
/// canonical. Repeated request IDs are allowed and resolved by Machine.
pub fn requests(c: Command) -> Option<Vec<Request>> {
    requests_ref(&c)
}
pub fn len(c: &Command) -> usize {
    1 + c.tail.iter().take_while(|e| e.is_some()).count()
}

/// Local projection of a validated command, shared only while work is live.
/// Empty slots carry no allocation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct DecodedBatch(Option<Arc<Vec<Request>>>);

impl DecodedBatch {
    pub(crate) fn decode(command: &Command) -> Option<Self> {
        requests_ref(command).map(|requests| Self(Some(Arc::new(requests))))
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
            Value::Command(ref c) => requests_ref(c).ok_or(BatchError::Invalid)?,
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

#[cfg(test)]
mod projection_tests {
    use super::*;
    use crate::ledger::request_of;

    #[test]
    fn scalar_batch_projection_matches_singleton_conversion() {
        let operations = [
            Operation::Get { key: u32::MAX },
            Operation::Put {
                key: 0,
                value: u64::MAX,
            },
            Operation::Delete { key: 7 },
        ];
        for count in [1, 2, 64, MAX_BATCH] {
            let expected: Vec<_> = (0..count)
                .map(|i| Request {
                    id: RequestId {
                        client: u64::MAX,
                        sequence: (i / 2) as u64,
                    },
                    operation: operations[i % operations.len()],
                })
                .collect();
            let command = build(&expected, PeerId(2), u64::MAX).unwrap();
            assert_eq!(len(&command), count);
            assert_eq!(requests(command).unwrap(), expected);
            assert_eq!(validate_tail(&command), Some(()));
            for (entry, request) in command.tail.iter().flatten().zip(&expected[1..]) {
                let singleton = command_from(*request, 2, u64::MAX);
                assert_eq!(entry.client, singleton.client);
                assert_eq!(entry.sequence, singleton.sequence);
                assert_eq!(entry.operation, singleton.operation);
                assert_eq!(entry.key, singleton.key);
                assert_eq!(entry.value, singleton.value);
                assert_eq!(request_of(singleton), Some(*request));
            }
            assert_eq!(DecodedBatch::decode(&command).unwrap().as_slice(), expected);
        }
    }

    #[test]
    fn scalar_projection_rejects_bad_tags_values_and_noncanonical_padding() {
        let request = Request {
            id: RequestId {
                client: 4,
                sequence: 9,
            },
            operation: Operation::Put { key: 1, value: 2 },
        };
        let command = build(&[request, request, request], PeerId(0), 0).unwrap();
        for (operation, value) in [(0, 1), (2, 1), (3, 0), (255, u64::MAX)] {
            let mut bad = command;
            let mut tail = bad.tail[1].unwrap();
            tail.operation = operation;
            tail.value = value;
            bad.tail[1] = Some(tail);
            assert!(requests(bad).is_none());
            assert!(validate_tail(&bad).is_none());
            let mut bad_head = command;
            bad_head.operation = operation;
            bad_head.value = value;
            assert!(requests(bad_head).is_none());
        }
        let mut gap = command;
        gap.tail[0] = None;
        assert!(requests(gap).is_none());
        assert!(validate_tail(&gap).is_none());
    }
}
