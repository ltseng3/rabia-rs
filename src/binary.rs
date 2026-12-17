use crate::binary_store::{BinaryStore, Blob};
use crate::kv::{Operation, Response};
use crate::payload::SharedPayload;
use crate::v16_application::PointValue;
use crate::wire::DecodeError;
use std::ops::Range;

/// The length of a singleton batch is the client request size limit.
pub const MAX_BATCH_BYTES: usize = 1_572_864;
pub(crate) const MAX_KEY_BYTES: usize = MAX_BATCH_BYTES - 10;
pub(crate) const MAX_VALUE_BYTES: usize = MAX_BATCH_BYTES - 10;
pub(crate) const BINARY_COMMAND: u8 = 3;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BinaryOperation {
    Get { key: Vec<u8> },
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BinaryResponse(pub Option<Vec<u8>>);

pub(crate) fn encode(
    operations: &[BinaryOperation],
    count_limit: usize,
) -> Result<Vec<u8>, DecodeError> {
    if operations.is_empty() || operations.len() > count_limit {
        return Err(DecodeError::Invalid);
    }
    let mut len = 1;
    for op in operations {
        let (key, value) = match op {
            BinaryOperation::Get { key } | BinaryOperation::Delete { key } => (key, None),
            BinaryOperation::Put { key, value } => (key, Some(value)),
        };
        if key.len() > MAX_KEY_BYTES || value.is_some_and(|v| v.len() > MAX_VALUE_BYTES) {
            return Err(DecodeError::Invalid);
        }
        len += 5 + key.len() + value.map_or(0, |v| 4 + v.len());
        if len > MAX_BATCH_BYTES {
            return Err(DecodeError::Invalid);
        }
    }
    let mut out = Vec::with_capacity(len);
    out.push(operations.len() as u8);
    for op in operations {
        let (tag, key, value) = match op {
            BinaryOperation::Get { key } => (0, key, None),
            BinaryOperation::Put { key, value } => (1, key, Some(value)),
            BinaryOperation::Delete { key } => (2, key, None),
        };
        out.push(tag);
        out.extend((key.len() as u32).to_be_bytes());
        out.extend(key);
        if let Some(value) = value {
            out.extend((value.len() as u32).to_be_bytes());
            out.extend(value);
        }
    }
    Ok(out)
}

struct Entry {
    tag: u8,
    key: Range<usize>,
    value: Option<Range<usize>>,
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Reader<'_> {
    fn field(&mut self, max: usize) -> Result<Range<usize>, DecodeError> {
        let header = self
            .bytes
            .get(self.pos..self.pos + 4)
            .ok_or(DecodeError::Truncated)?;
        let len = u32::from_be_bytes(header.try_into().unwrap()) as usize;
        if len > max {
            return Err(DecodeError::Invalid);
        }
        let start = self.pos + 4;
        let end = start + len;
        if end > self.bytes.len() {
            return Err(DecodeError::Truncated);
        }
        self.pos = end;
        Ok(start..end)
    }
    fn next(&mut self) -> Result<Entry, DecodeError> {
        let tag = *self.bytes.get(self.pos).ok_or(DecodeError::Truncated)?;
        if tag > 2 {
            return Err(DecodeError::Invalid);
        }
        self.pos += 1;
        let key = self.field(MAX_KEY_BYTES)?;
        let value = if tag == 1 {
            Some(self.field(MAX_VALUE_BYTES)?)
        } else {
            None
        };
        Ok(Entry { tag, key, value })
    }
}

pub(crate) fn validate(bytes: &[u8], count_limit: usize) -> Result<usize, DecodeError> {
    let count = *bytes.first().ok_or(DecodeError::Truncated)? as usize;
    if count == 0 || count > count_limit || bytes.len() > MAX_BATCH_BYTES {
        return Err(DecodeError::Invalid);
    }
    let mut reader = Reader { bytes, pos: 1 };
    for _ in 0..count {
        reader.next()?;
    }
    if reader.pos != bytes.len() {
        return Err(DecodeError::Trailing);
    }
    Ok(count)
}

/// Visit a canonical legacy binary body without allocating decoded fields.
/// Callers must not mutate application state during validation.
pub(crate) fn visit_points<'a>(
    bytes: &'a [u8],
    mut visit: impl FnMut(u8, &'a [u8], Option<&'a [u8]>) -> bool,
) -> Result<(), DecodeError> {
    visit_point_ranges(bytes, |tag, key, value| {
        visit(tag, &bytes[key], value.map(|r| &bytes[r]))
    })
}

/// The same reader, with offsets into the immutable command rather than
/// references. Enables an owner-local reusable normalization buffer.
pub(crate) fn visit_point_ranges(
    bytes: &[u8],
    mut visit: impl FnMut(u8, Range<usize>, Option<Range<usize>>) -> bool,
) -> Result<(), DecodeError> {
    let count = *bytes.first().ok_or(DecodeError::Truncated)? as usize;
    if count == 0 || count > crate::MAX_BATCH || bytes.len() > MAX_BATCH_BYTES {
        return Err(DecodeError::Invalid);
    }
    let mut reader = Reader { bytes, pos: 1 };
    for _ in 0..count {
        let entry = reader.next()?;
        if !visit(entry.tag, entry.key, entry.value) {
            return Err(DecodeError::Invalid);
        }
    }
    if reader.pos != bytes.len() {
        return Err(DecodeError::Trailing);
    }
    Ok(())
}

/// Split an already validated client body at operation boundaries. The byte
/// target is soft for a single operation; the validated group is the hard cap.
pub(crate) fn partition(
    bytes: &[u8],
    count_cap: usize,
    byte_target: usize,
) -> Vec<(u8, Range<usize>)> {
    let mut reader = Reader { bytes, pos: 1 };
    let mut start = 1;
    let mut count = 0;
    let mut batches = Vec::new();
    for _ in 0..bytes[0] {
        let operation_start = reader.pos;
        reader.next().expect("validated binary operation");
        if count != 0 && (count as usize == count_cap || reader.pos - start + 1 > byte_target) {
            batches.push((count, start..operation_start));
            start = operation_start;
            count = 0;
        }
        count += 1;
    }
    batches.push((count, start..reader.pos));
    batches
}

pub(crate) struct ApplicationStore(BinaryStore);

impl Default for ApplicationStore {
    fn default() -> Self {
        Self(BinaryStore::new())
    }
}

// Keep the legacy Blob path intact. The ordered point path transfers its
// independently owned inline/heap value without allocating or borrowing.
#[derive(Debug)]
pub(crate) enum AppliedValue {
    Legacy(Option<Blob>),
    Point(Option<PointValue>),
}

impl AppliedValue {
    pub(crate) fn from_point(value: Option<PointValue>) -> Self {
        Self::Point(value)
    }

    pub(crate) fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Legacy(value) => value.as_ref().map(Blob::bytes),
            Self::Point(value) => value.as_ref().map(PointValue::as_slice),
        }
    }

    pub(crate) fn scalar(&self) -> Option<Response> {
        match self.as_bytes() {
            None => Some(Response::Value(None)),
            Some(v) => Some(Response::Value(Some(u64::from_be_bytes(
                v.try_into().ok()?,
            )))),
        }
    }
}

impl ApplicationStore {
    pub(crate) fn scalar(&mut self, op: Operation) -> AppliedValue {
        let value = match op {
            Operation::Get { key } => self.0.get(&Blob::InlineKey(key.to_be_bytes())),
            Operation::Put { key, value } => self.0.write(
                Blob::InlineKey(key.to_be_bytes()),
                Some(Blob::InlineValue(value.to_be_bytes())),
            ),
            Operation::Delete { key } => self.0.write(Blob::InlineKey(key.to_be_bytes()), None),
        };
        AppliedValue::Legacy(value)
    }

    pub(crate) fn binary(&mut self, body: &SharedPayload, mut reply: impl FnMut(AppliedValue)) {
        let mut reader = Reader {
            bytes: body.as_slice(),
            pos: 1,
        };
        let shared = |range: Range<usize>| {
            Blob::from_body(body, range.start, range.end).expect("validated byte range")
        };
        for _ in 0..body.as_slice()[0] {
            let e = reader.next().expect("validated binary operation");
            let key = shared(e.key);
            let previous = match e.tag {
                0 => self.0.get(&key),
                1 => self.0.write(key, e.value.map(shared)),
                2 => self.0.write(key, None),
                _ => unreachable!("validated operation tag"),
            };
            reply(AppliedValue::Legacy(previous));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire;

    #[test]
    fn codec_is_canonical_and_binary_groups_split_only_at_operation_boundaries() {
        let batch = [
            BinaryOperation::Put {
                key: vec![0, 255],
                value: vec![],
            },
            BinaryOperation::Get { key: vec![] },
            BinaryOperation::Delete {
                key: vec![255, 0, 1],
            },
        ];
        let bytes = encode(&batch, 3).unwrap();
        assert_eq!(
            bytes,
            [
                3, 1, 0, 0, 0, 2, 0, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3, 255, 0, 1,
            ]
        );
        assert_eq!(validate(&bytes, 3), Ok(3));
        for end in 0..bytes.len() {
            assert_eq!(validate(&bytes[..end], 3), Err(DecodeError::Truncated));
        }
        assert_eq!(partition(&bytes, 2, 99), [(2, 1..17), (1, 17..25)]);
        assert_eq!(
            partition(&bytes, 3, 9),
            [(1, 1..12), (1, 12..17), (1, 17..25)]
        );
        assert_eq!(validate(&bytes, 2), Err(DecodeError::Invalid));

        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(validate(&trailing, 3), Err(DecodeError::Trailing));
        let mut invalid = bytes.clone();
        invalid[1] = 255;
        assert_eq!(validate(&invalid, 3), Err(DecodeError::Invalid));
        invalid[1] = 1;
        invalid[2..6].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(validate(&invalid, 3), Err(DecodeError::Invalid));

        assert_eq!(wire::decode_binary_response(&[0]), Ok(BinaryResponse(None)));
        assert_eq!(
            wire::decode_binary_response(&[1, 0, 0, 0, 0]),
            Ok(BinaryResponse(Some(vec![])))
        );
        assert_eq!(
            wire::decode_binary_response(&[1, 0, 0, 0, 0, 1]),
            Err(DecodeError::Trailing)
        );
        assert_eq!(
            wire::decode_binary_response(&[1, 0, 0, 0, 1]),
            Err(DecodeError::Truncated)
        );
    }

    #[test]
    fn maximum_binary_request_is_exact() {
        let op = |len| BinaryOperation::Put {
            key: vec![],
            value: vec![255; len],
        };
        let maximum = encode(&[op(MAX_VALUE_BYTES)], 1).unwrap();
        assert_eq!(maximum.len(), MAX_BATCH_BYTES);
        assert_eq!(validate(&maximum, 1), Ok(1));
        assert_eq!(
            encode(&[op(MAX_VALUE_BYTES + 1)], 1),
            Err(DecodeError::Invalid)
        );
    }
}
