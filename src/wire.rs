//! Canonical, bounded binary peer codec. Tested, not yet formally verified.
//! Transport binds sender and cluster; decoded bytes alone are not authentic.
use crate::batch::BatchId;
use crate::binary::{self, BINARY_COMMAND, BinaryOperation, BinaryResponse};
use crate::byte_pool::BytePool;
use crate::ledger::request_from_fields;
use crate::payload::SharedPayload;
use crate::request::{Operation, Request, RequestId};
use crate::rules::MAX_BATCH_TAIL;
use crate::smr::PeerMessage;
use crate::{BatchItem, Command, MAX_BATCH, Message, Phase, Slot, Tail, Value, Vote};
use std::sync::Arc;

pub const COMMAND_LEN: usize = 39;
const BATCH_ITEM_LEN: usize = 29;
// The largest fixed prefix is the known-vote header plus the batch head.
pub(crate) const LEGACY_FRAME: usize = 64 + MAX_BATCH_TAIL * BATCH_ITEM_LEN;
pub const MAX_FRAME: usize = 19 + COMMAND_LEN + binary::MAX_BATCH_BYTES;
const _: () = assert!(MAX_BATCH <= u8::MAX as usize && MAX_FRAME <= u32::MAX as usize);
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    Truncated,
    Invalid,
    Trailing,
    Capacity,
}

fn put_command(out: &mut Vec<u8>, c: &Command) {
    out.extend(c.client.to_be_bytes());
    out.extend(c.sequence.to_be_bytes());
    out.extend(c.proxy_sequence.to_be_bytes());
    out.extend(c.proxy.to_be_bytes());
    out.push(c.operation);
    out.extend(c.key.to_be_bytes());
    out.extend(c.value.to_be_bytes());
}
fn put_batch(out: &mut Vec<u8>, c: &Command) {
    put_command(out, c);
    if let Some(binary) = c.tail.binary() {
        out.extend_from_slice(binary.as_slice());
        return;
    }
    out.push(crate::batch::len(c) as u8);
    for e in c.tail.as_slice() {
        out.extend(e.client.to_be_bytes());
        out.extend(e.sequence.to_be_bytes());
        out.push(e.operation);
        out.extend(e.key.to_be_bytes());
        out.extend(e.value.to_be_bytes());
    }
}
fn put_value(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Empty => out.push(0),
        Value::Command(c) => {
            out.push(1);
            put_batch(out, c);
        }
    }
}
fn put_batch_id(out: &mut Vec<u8>, id: &BatchId) {
    out.extend(id.proxy.to_be_bytes());
    out.extend(id.incarnation.client.to_be_bytes());
    out.extend(id.incarnation.sequence.to_be_bytes());
    out.extend(id.sequence.to_be_bytes());
}
fn encode_into(out: &mut Vec<u8>, m: &PeerMessage) {
    match m {
        PeerMessage::Request(c) => {
            out.push(0);
            put_batch(out, c);
        }
        PeerMessage::Consensus { slot, message } => match message {
            Message::Proposal(c) => {
                out.push(1);
                out.extend(slot.0.to_be_bytes());
                put_batch(out, c);
            }
            Message::State { phase, value } => {
                out.push(2);
                out.extend(slot.0.to_be_bytes());
                out.extend(phase.0.to_be_bytes());
                put_value(out, value);
            }
            Message::Vote { phase, vote } => {
                out.push(3);
                out.extend(slot.0.to_be_bytes());
                out.extend(phase.0.to_be_bytes());
                match vote {
                    Vote::Unknown => out.push(0),
                    Vote::Known(v) => {
                        out.push(1);
                        put_value(out, v);
                    }
                }
            }
        },
        PeerMessage::Decision { slot, value } => {
            out.push(4);
            out.extend(slot.0.to_be_bytes());
            put_value(out, value);
        }
        PeerMessage::CatchUp { from } => {
            out.push(5);
            out.extend(from.0.to_be_bytes());
        }
        PeerMessage::BatchAck(id) | PeerMessage::BatchReady(id) | PeerMessage::BatchFetch(id) => {
            out.push(match m {
                PeerMessage::BatchAck(_) => 6,
                PeerMessage::BatchReady(_) => 7,
                _ => 8,
            });
            put_batch_id(out, id);
        }
    }
}
/// Exact encoded peer body length.
pub(crate) fn encoded_len(m: &PeerMessage) -> usize {
    match m {
        PeerMessage::Request(c) => 1 + batch_len(c),
        PeerMessage::Consensus { message, .. } => consensus_len(message),
        PeerMessage::Decision { value, .. } => decision_len(value),
        PeerMessage::CatchUp { .. } => 9,
        PeerMessage::BatchAck(_) | PeerMessage::BatchReady(_) | PeerMessage::BatchFetch(_) => 27,
    }
}

fn batch_len(c: &Command) -> usize {
    COMMAND_LEN
        + c.tail.binary().map_or_else(
            || 1 + BATCH_ITEM_LEN * c.tail.as_slice().len(),
            |b| b.as_slice().len(),
        )
}

fn value_len(v: &Value) -> usize {
    1 + match v {
        Value::Empty => 0,
        Value::Command(c) => batch_len(c),
    }
}

pub(crate) fn consensus_len(message: &Message) -> usize {
    match message {
        Message::Proposal(c) => 9 + batch_len(c),
        Message::State { value, .. } => 17 + value_len(value),
        Message::Vote { vote, .. } => {
            18 + match vote {
                Vote::Unknown => 0,
                Vote::Known(v) => value_len(v),
            }
        }
    }
}

pub(crate) fn decision_len(value: &Value) -> usize {
    9 + value_len(value)
}

pub(crate) const PEER_PREFIX: usize = 4;
pub(crate) const MAX_DECISION_FRAME: usize =
    10 + COMMAND_LEN + binary::MAX_BATCH_BYTES + PEER_PREFIX;

pub fn encode(m: PeerMessage) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded_len(&m));
    encode_into(&mut out, &m);
    out
}
/// Encode directly into the framed buffer; no intermediate payload copy.
pub(crate) fn encode_framed(m: &PeerMessage) -> Result<Vec<u8>, DecodeError> {
    let expected = encoded_len(m);
    if !crate::payload::valid_frame_length(expected, MAX_FRAME) {
        return Err(DecodeError::Invalid);
    }
    let mut out = Vec::with_capacity(expected + PEER_PREFIX);
    out.extend_from_slice(&(expected as u32).to_be_bytes());
    encode_into(&mut out, m);
    if out.len() != expected + PEER_PREFIX {
        return Err(DecodeError::Invalid);
    }
    Ok(out)
}
struct Reader<'a> {
    bytes: &'a [u8],
    budget: Option<&'a Arc<BytePool>>,
    policy: Option<crate::v16_policy::Policy>,
}
impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self
            .bytes
            .split_at_checked(N)
            .ok_or(DecodeError::Truncated)?;
        self.bytes = tail;
        head.try_into().map_err(|_| DecodeError::Truncated)
    }
    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take::<1>()?[0])
    }
    fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_be_bytes(self.take()?))
    }
    fn batch_id(&mut self) -> Result<BatchId, DecodeError> {
        Ok(BatchId {
            proxy: u16::from_be_bytes(self.take()?),
            incarnation: RequestId {
                client: self.u64()?,
                sequence: self.u64()?,
            },
            sequence: self.u64()?,
        })
    }
    fn command_fields(&mut self) -> Result<Command, DecodeError> {
        Ok(Command {
            client: self.u64()?,
            sequence: self.u64()?,
            proxy_sequence: self.u64()?,
            proxy: u16::from_be_bytes(self.take()?),
            operation: self.u8()?,
            key: u32::from_be_bytes(self.take()?),
            value: self.u64()?,
            tail: Tail::empty(),
        })
    }
    fn command(&mut self) -> Result<(Command, Request), DecodeError> {
        let c = self.command_fields()?;
        let head = request_from_fields(c.client, c.sequence, c.operation, c.key, c.value)
            .ok_or(DecodeError::Invalid)?;
        Ok((c, head))
    }
    fn batch(&mut self) -> Result<Command, DecodeError> {
        let mut c = self.command_fields()?;
        if c.operation == BINARY_COMMAND {
            if c.key != 0 || c.value != 0 || (self.policy.is_some() && c.proxy == u16::MAX) {
                return Err(DecodeError::Invalid);
            }
            if let Some(policy) = self.policy {
                policy
                    .validate_binary(self.bytes)
                    .map_err(|_| DecodeError::Invalid)?;
            } else {
                binary::validate(self.bytes, MAX_BATCH)?;
            }
            let body = match self.budget {
                Some(budget) => budget.copy(self.bytes).ok_or(DecodeError::Capacity)?,
                None => SharedPayload::from_vec(self.bytes.to_vec(), binary::MAX_BATCH_BYTES)
                    .ok_or(DecodeError::Invalid)?,
            };
            self.bytes = &[];
            c.tail = Tail::from_binary(body);
            return Ok(c);
        }
        request_from_fields(c.client, c.sequence, c.operation, c.key, c.value)
            .ok_or(DecodeError::Invalid)?;
        let count = self.u8()? as usize;
        if count == 0 || count > MAX_BATCH {
            return Err(DecodeError::Invalid);
        }
        if let Some(policy) = self.policy {
            // The only scalar envelope permitted by canonical V16 is the
            // exact reserved idle marker. The lane owner also checks its lane.
            if c.proxy == u16::MAX {
                if count != 1
                    || u16::try_from(c.proxy_sequence)
                        .ok()
                        .is_none_or(|lane| !crate::pipeline::is_idle(&c, lane))
                {
                    return Err(DecodeError::Invalid);
                }
            } else if !policy.accepts_scalar(count) {
                return Err(DecodeError::Invalid);
            }
        }
        let size = BATCH_ITEM_LEN * (count - 1);
        if self.bytes.len() < size {
            return Err(DecodeError::Truncated);
        }
        let mut tail = Vec::with_capacity(count - 1);
        for _ in 0..count - 1 {
            tail.push(BatchItem {
                client: self.u64()?,
                sequence: self.u64()?,
                operation: self.u8()?,
                key: u32::from_be_bytes(self.take()?),
                value: self.u64()?,
            });
        }
        c.tail = Tail::from_vec(tail).ok_or(DecodeError::Invalid)?;
        crate::batch::validate_tail(&c).ok_or(DecodeError::Invalid)?;
        Ok(c)
    }
    fn value(&mut self) -> Result<Value, DecodeError> {
        match self.u8()? {
            0 => Ok(Value::Empty),
            1 => Ok(Value::Command(self.batch()?)),
            _ => Err(DecodeError::Invalid),
        }
    }
}
pub fn decode(bytes: &[u8]) -> Result<PeerMessage, DecodeError> {
    decode_in(bytes, None)
}

pub(crate) fn decode_in(
    bytes: &[u8],
    budget: Option<&Arc<BytePool>>,
) -> Result<PeerMessage, DecodeError> {
    decode_in_policy(bytes, budget, None)
}

/// Decode with the negotiated policy. Validation precedes the retained-body
/// copy, including Decision frames used for catch-up.
pub(crate) fn decode_in_policy(
    bytes: &[u8],
    budget: Option<&Arc<BytePool>>,
    policy: Option<crate::v16_policy::Policy>,
) -> Result<PeerMessage, DecodeError> {
    if bytes.len() > MAX_FRAME {
        return Err(DecodeError::Invalid);
    }
    let mut r = Reader {
        bytes,
        budget,
        policy,
    };
    let m = match r.u8()? {
        0 => PeerMessage::Request(r.batch()?),
        1 => PeerMessage::Consensus {
            slot: Slot(r.u64()?),
            message: Message::Proposal(r.batch()?),
        },
        2 => PeerMessage::Consensus {
            slot: Slot(r.u64()?),
            message: Message::State {
                phase: Phase(r.u64()?),
                value: r.value()?,
            },
        },
        3 => {
            let slot = Slot(r.u64()?);
            let phase = Phase(r.u64()?);
            let vote = match r.u8()? {
                0 => Vote::Unknown,
                1 => Vote::Known(r.value()?),
                _ => return Err(DecodeError::Invalid),
            };
            PeerMessage::Consensus {
                slot,
                message: Message::Vote { phase, vote },
            }
        }
        4 => PeerMessage::Decision {
            slot: Slot(r.u64()?),
            value: r.value()?,
        },
        5 => PeerMessage::CatchUp {
            from: Slot(r.u64()?),
        },
        6 => PeerMessage::BatchAck(r.batch_id()?),
        7 => PeerMessage::BatchReady(r.batch_id()?),
        8 => PeerMessage::BatchFetch(r.batch_id()?),
        _ => return Err(DecodeError::Invalid),
    };
    if !r.bytes.is_empty() {
        return Err(DecodeError::Trailing);
    }
    Ok(m)
}

// Client wire compatibility: ordinary requests retain their old 40-byte
// body; only peer messages use the new batch encoding.
pub fn encode_client(r: crate::request::Request) -> Vec<u8> {
    let mut out = vec![0];
    put_command(&mut out, &r.command(crate::PeerId(0), 0));
    out
}
pub fn decode_client(bytes: &[u8]) -> Result<crate::request::Request, DecodeError> {
    let mut r = Reader {
        bytes,
        budget: None,
        policy: None,
    };
    if r.u8()? != 0 {
        return Err(DecodeError::Invalid);
    }
    let (c, head) = r.command()?;
    if c.proxy != 0 || c.proxy_sequence != 0 || !r.bytes.is_empty() {
        return Err(DecodeError::Invalid);
    }
    Ok(head)
}

pub fn encode_submission(operation: Operation) -> [u8; 14] {
    let (op, key, value) = match operation {
        Operation::Get { key } => (0, key, 0),
        Operation::Put { key, value } => (1, key, value),
        Operation::Delete { key } => (2, key, 0),
    };
    let mut frame = [0; 14];
    frame[0] = 7;
    frame[1] = op;
    frame[2..6].copy_from_slice(&key.to_be_bytes());
    frame[6..].copy_from_slice(&value.to_be_bytes());
    frame
}

pub(crate) fn decode_submission(bytes: &[u8]) -> Result<Operation, DecodeError> {
    if bytes.first() == Some(&0) {
        // Compatibility with existing tools. A legacy ID has no server meaning.
        return Ok(decode_client(bytes)?.operation);
    }
    let mut r = Reader {
        bytes,
        budget: None,
        policy: None,
    };
    if r.u8()? != 7 {
        return Err(DecodeError::Invalid);
    }
    let (op, key, value) = (r.u8()?, u32::from_be_bytes(r.take()?), r.u64()?);
    if !r.bytes.is_empty() {
        return Err(DecodeError::Trailing);
    }
    match op {
        0 if value == 0 => Ok(Operation::Get { key }),
        1 => Ok(Operation::Put { key, value }),
        2 if value == 0 => Ok(Operation::Delete { key }),
        _ => Err(DecodeError::Invalid),
    }
}
pub fn encode_response(r: crate::request::Response) -> Vec<u8> {
    use crate::request::Response;
    match r {
        Response::Value(None) => vec![0],
        Response::Value(Some(v)) => {
            let mut b = vec![1];
            b.extend(v.to_be_bytes());
            b
        }
        Response::IdConflict => vec![2],
    }
}
pub fn decode_response(bytes: &[u8]) -> Result<crate::request::Response, DecodeError> {
    use crate::request::Response;
    match bytes {
        [0] => Ok(Response::Value(None)),
        [2] => Ok(Response::IdConflict),
        [1, rest @ ..] if rest.len() == 8 => Ok(Response::Value(Some(u64::from_be_bytes(
            rest.try_into().map_err(|_| DecodeError::Invalid)?,
        )))),
        _ => Err(DecodeError::Invalid),
    }
}

/// Encode one binary client group (body only), using the same bounded
/// operation sequence as the peer command codec.
pub fn encode_binary_submission(operations: &[BinaryOperation]) -> Result<Vec<u8>, DecodeError> {
    binary::encode(operations, crate::runtime::MAX_CLIENT_BATCH)
}

pub fn decode_binary_response(bytes: &[u8]) -> Result<BinaryResponse, DecodeError> {
    match bytes {
        [0] => Ok(BinaryResponse(None)),
        [1, rest @ ..] if rest.len() >= 4 => {
            let (header, value) = rest.split_at(4);
            let size = u32::from_be_bytes(header.try_into().unwrap()) as usize;
            if size > binary::MAX_VALUE_BYTES {
                return Err(DecodeError::Invalid);
            }
            if value.len() < size {
                return Err(DecodeError::Truncated);
            }
            if value.len() > size {
                return Err(DecodeError::Trailing);
            }
            Ok(BinaryResponse(Some(value.to_vec())))
        }
        _ => Err(DecodeError::Invalid),
    }
}

#[cfg(test)]
mod framing_tests {
    use super::*;
    #[test]
    fn direct_framing_matches_existing_codec() {
        let c = Command::sample(17);
        for m in [
            PeerMessage::Request(c.clone()),
            PeerMessage::Consensus {
                slot: Slot(5),
                message: Message::Proposal(c.clone()),
            },
            PeerMessage::Consensus {
                slot: Slot(5),
                message: Message::State {
                    phase: Phase(2),
                    value: Value::Command(c.clone()),
                },
            },
            PeerMessage::Consensus {
                slot: Slot(5),
                message: Message::Vote {
                    phase: Phase(2),
                    vote: Vote::Unknown,
                },
            },
            PeerMessage::Consensus {
                slot: Slot(5),
                message: Message::Vote {
                    phase: Phase(2),
                    vote: Vote::Known(Value::Command(c.clone())),
                },
            },
            PeerMessage::Decision {
                slot: Slot(5),
                value: Value::Empty,
            },
            PeerMessage::CatchUp { from: Slot(5) },
            PeerMessage::BatchAck(BatchId::of(&c)),
            PeerMessage::BatchReady(BatchId::of(&c)),
            PeerMessage::BatchFetch(BatchId::of(&c)),
        ] {
            let bytes = encode_framed(&m).unwrap();
            assert_eq!(
                u32::from_be_bytes(bytes[..PEER_PREFIX].try_into().unwrap()) as usize,
                bytes.len() - PEER_PREFIX
            );
            assert_eq!(encoded_len(&m), bytes.len() - PEER_PREFIX);
            assert_eq!(&bytes[PEER_PREFIX..], encode(m.clone()));
            assert_eq!(decode(&bytes[PEER_PREFIX..]), Ok(m));
        }
    }
    #[test]
    fn binary_messages_round_trip_with_exact_content_and_32_bit_framing() {
        let op = |last| {
            let mut value = vec![255; 70_000];
            value.push(last);
            BinaryOperation::Put {
                key: vec![0, 255, 0],
                value,
            }
        };
        let command = |last| {
            let bytes = encode_binary_submission(&[op(last)]).unwrap();
            let body = SharedPayload::from_vec(bytes, binary::MAX_BATCH_BYTES).unwrap();
            crate::batch::build_binary(body, BatchId::of(&Command::sample(17)))
        };
        let c = command(1);
        assert_eq!(c, command(1));
        assert_ne!(c, command(2));
        assert!(crate::ledger::request_ref(&c).is_none());
        assert!(crate::batch::requests(c.clone()).is_none());

        for message in [
            PeerMessage::Request(c.clone()),
            PeerMessage::Consensus {
                slot: Slot(1),
                message: Message::Proposal(c.clone()),
            },
            PeerMessage::Consensus {
                slot: Slot(1),
                message: Message::State {
                    phase: Phase(2),
                    value: Value::Command(c.clone()),
                },
            },
            PeerMessage::Consensus {
                slot: Slot(1),
                message: Message::Vote {
                    phase: Phase(2),
                    vote: Vote::Known(Value::Command(c.clone())),
                },
            },
            PeerMessage::Decision {
                slot: Slot(1),
                value: Value::Command(c.clone()),
            },
        ] {
            let frame = encode_framed(&message).unwrap();
            assert!(frame.len() > u16::MAX as usize);
            assert_eq!(frame.len(), encoded_len(&message) + PEER_PREFIX);
            assert_eq!(decode(&frame[PEER_PREFIX..]), Ok(message));
            let mut invalid = frame[PEER_PREFIX..].to_vec();
            invalid.push(0);
            assert_eq!(decode(&invalid), Err(DecodeError::Trailing));
            assert_eq!(
                decode(&frame[PEER_PREFIX..frame.len() - 1]),
                Err(DecodeError::Truncated)
            );
        }
    }

    #[test]
    fn batch_wire_validation_rejects_bad_tail_without_materializing_requests() {
        let mut c = Command::sample(17);
        let item = BatchItem {
            client: 8,
            sequence: 9,
            operation: 1,
            key: 10,
            value: 11,
        };
        c.tail = Tail::from_vec(vec![item; 2]).unwrap();
        let valid = encode(PeerMessage::Request(c.clone()));
        assert_eq!(decode(&valid), Ok(PeerMessage::Request(c.clone())));
        for (operation, value) in [(0u8, 1u64), (2, 1), (3, 0), (255, u64::MAX)] {
            let mut bad = valid.clone();
            let tail = 1 + COMMAND_LEN + 1 + BATCH_ITEM_LEN;
            bad[tail + 16] = operation;
            bad[tail + 21..tail + 29].copy_from_slice(&value.to_be_bytes());
            assert_eq!(decode(&bad), Err(DecodeError::Invalid));
            assert_eq!(decode(&bad[..bad.len() - 1]), Err(DecodeError::Truncated));
        }
    }

    #[test]
    fn spreader_controls_use_exact_keys_and_reject_trailing_or_truncated_frames() {
        let id = BatchId {
            proxy: u16::MAX - 1,
            sequence: u64::MAX,
            incarnation: RequestId {
                client: 9,
                sequence: 72,
            },
        };
        for m in [
            PeerMessage::BatchAck(id),
            PeerMessage::BatchReady(id),
            PeerMessage::BatchFetch(id),
        ] {
            let mut bytes = encode(m.clone());
            assert_eq!(bytes.len(), 27);
            assert_eq!(decode(&bytes), Ok(m));
            for n in 1..bytes.len() {
                assert_eq!(decode(&bytes[..n]), Err(DecodeError::Truncated));
            }
            bytes.push(0);
            assert_eq!(decode(&bytes), Err(DecodeError::Trailing));
        }
    }
}
