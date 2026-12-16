//! Bounded immutable dynamically allocated batches. The proxy assigns one ordering key
//! to the entire batch. Every replica proposes the exact same batch bytes.
use crate::batch_apply::OrderedMachine;
use crate::binary::{self, BINARY_COMMAND};
use crate::kv::{Operation, Request, RequestId, Response};
use crate::ledger::{batch_item_from, command_from, request_from_fields};
use crate::payload::SharedPayload;
use crate::{Command, MAX_BATCH, PeerId, Tail, Value};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchError {
    Invalid,
    WrongSlot,
}

pub use crate::batch_id::BatchId;

impl BatchId {
    /// Identity assigned to an immutable batch by its origin.
    pub fn new(proxy: PeerId, incarnation: RequestId, sequence: u64) -> Self {
        Self {
            sequence,
            proxy: proxy.0,
            incarnation,
        }
    }

    pub(crate) fn of(command: &Command) -> Self {
        Self::new(
            PeerId(command.proxy),
            RequestId {
                client: command.client,
                sequence: command.sequence,
            },
            command.proxy_sequence,
        )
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

pub(crate) fn build_binary(body: SharedPayload, id: BatchId) -> Command {
    Command {
        client: id.incarnation.client,
        sequence: id.incarnation.sequence,
        proxy_sequence: id.sequence,
        proxy: id.proxy,
        operation: BINARY_COMMAND,
        key: 0,
        value: 0,
        tail: Tail::from_binary(body),
    }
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
    c.tail = Tail::from_vec(requests.map(batch_item_from).collect())?;
    Some(c)
}
// The tail contains exactly the present entries: no padding or holes.
fn visit_tail(c: &Command, mut visit: impl FnMut(Request)) -> Option<()> {
    for e in c.tail.as_slice() {
        visit(request_from_fields(
            e.client,
            e.sequence,
            e.operation,
            e.key,
            e.value,
        )?);
    }
    Some(())
}

// The wire reader already validates the head while reading it. It needs
// canonical tail validation, not a heap-allocated Vec it will discard.
pub(crate) fn validate_tail(c: &Command) -> Option<()> {
    visit_tail(c, |_| {})
}

fn requests_ref(c: &Command) -> Option<Vec<Request>> {
    if c.tail.binary().is_some() {
        return None;
    }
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
    c.tail.binary().map_or_else(
        || 1 + c.tail.as_slice().len(),
        |body| {
            let bytes = body.as_slice();
            // A legacy body cannot start with V16: its second byte is a tag.
            let offset = if bytes.starts_with(b"V16") { 4 } else { 0 };
            bytes.get(offset).copied().unwrap_or_default() as usize
        },
    )
}

/// Local projection of a validated command, shared only while work is live.
/// Empty slots carry no allocation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) enum DecodedBatch {
    #[default]
    Empty,
    Scalar(Arc<Vec<Request>>),
    Binary(SharedPayload),
    V16(SharedPayload),
}

impl DecodedBatch {
    pub(crate) fn decode(command: &Command) -> Option<Self> {
        Self::decode_with_policy(command, None)
    }

    pub(crate) fn decode_with_policy(
        command: &Command,
        policy: Option<crate::v16_policy::Policy>,
    ) -> Option<Self> {
        if let Some(body) = command.tail.binary() {
            if command.operation != BINARY_COMMAND || command.key != 0 || command.value != 0 {
                return None;
            }
            if let Some(policy) = policy {
                policy.validate_binary(body.as_slice()).ok()?;
                if policy.is_canonical() {
                    return Some(Self::V16(body.share()));
                }
            } else {
                binary::validate(body.as_slice(), MAX_BATCH).ok()?;
            }
            return Some(Self::Binary(body.share()));
        }
        let requests = requests_ref(command)?;
        if policy.is_some_and(|p| !p.accepts_scalar(requests.len())) {
            return None;
        }
        Some(Self::Scalar(Arc::new(requests)))
    }

    pub(crate) fn as_slice(&self) -> &[Request] {
        match self {
            Self::Scalar(requests) => requests,
            Self::Empty | Self::Binary(_) | Self::V16(_) => &[],
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Binary(body) => body.as_slice()[0] as usize,
            Self::V16(body) => body.as_slice()[4] as usize,
            _ => self.as_slice().len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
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
            assert_eq!(requests(command.clone()).unwrap(), expected);
            assert_eq!(validate_tail(&command), Some(()));
            for (entry, request) in command.tail.as_slice().iter().zip(&expected[1..]) {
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
    fn scalar_projection_rejects_bad_tags_values_and_oversized_tail() {
        let request = Request {
            id: RequestId {
                client: 4,
                sequence: 9,
            },
            operation: Operation::Put { key: 1, value: 2 },
        };
        let command = build(&[request, request, request], PeerId(0), 0).unwrap();
        for (operation, value) in [(0, 1), (2, 1), (3, 0), (255, u64::MAX)] {
            let mut bad = command.clone();
            let mut tail = bad.tail.as_slice().to_vec();
            tail[1].operation = operation;
            tail[1].value = value;
            bad.tail = Tail::from_vec(tail).unwrap();
            assert!(requests(bad.clone()).is_none());
            assert!(validate_tail(&bad).is_none());
            let mut bad_head = command.clone();
            bad_head.operation = operation;
            bad_head.value = value;
            assert!(requests(bad_head).is_none());
        }
        assert!(Tail::from_vec(vec![command.tail.as_slice()[0]; MAX_BATCH]).is_none());
    }
}
