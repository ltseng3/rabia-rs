use crate::kv::{Operation, Response, Store};
use crate::payload::SharedPayload;
use crate::wire::DecodeError;
use std::{borrow::Borrow, collections::BTreeMap, ops::Range};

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

#[derive(Clone, Debug)]
enum Blob {
    Scalar { bytes: [u8; 8], len: usize },
    Shared(SharedPayload, Range<usize>),
}

impl Blob {
    fn key(n: u32) -> Self {
        let mut bytes = [0; 8];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        Self::Scalar { bytes, len: 4 }
    }

    fn value(n: u64) -> Self {
        Self::Scalar {
            bytes: n.to_be_bytes(),
            len: 8,
        }
    }
}
impl Borrow<[u8]> for Blob {
    fn borrow(&self) -> &[u8] {
        match self {
            Self::Scalar { bytes, len } => &bytes[..*len],
            Self::Shared(body, range) => &body.as_slice()[range.clone()],
        }
    }
}
impl PartialEq for Blob {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Blob {}
impl PartialOrd for Blob {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Blob {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        Borrow::<[u8]>::borrow(self).cmp(other.borrow())
    }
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

/// Maps byte keys to stable local handles for the existing sequential Store.
/// The Store owns presence and returns the previous handle; the side table
/// owns the bytes for that handle. No handles cross the wire or enter consensus.
#[derive(Default)]
pub(crate) struct ApplicationStore {
    store: Store,
    keys: BTreeMap<Blob, u32>,
    values: Vec<Option<Blob>>,
}

#[derive(Debug)]
pub(crate) struct AppliedValue(Option<Blob>);

impl AppliedValue {
    pub(crate) fn as_bytes(&self) -> Option<&[u8]> {
        self.0.as_ref().map(Borrow::borrow)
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
    fn execute(&mut self, tag: u8, key: Blob, value: Option<Blob>) -> AppliedValue {
        let index = match self.keys.get(Borrow::<[u8]>::borrow(&key)) {
            Some(&index) => index,
            None if tag != 1 => return AppliedValue(None),
            None => {
                // The global slot cap times MAX_BATCH is below u32::MAX.
                let index = u32::try_from(self.values.len()).expect("application key limit");
                self.keys.insert(key, index);
                self.values.push(None);
                index
            }
        };
        let stored = &mut self.values[index as usize];
        if tag == 0 {
            return AppliedValue(self.store.get(index).and(stored.clone()));
        }
        let present = value.is_some().then_some(u64::from(index));
        let previous = self.store.write(index, present);
        AppliedValue(previous.and(std::mem::replace(stored, value)))
    }

    pub(crate) fn scalar(&mut self, op: Operation) -> AppliedValue {
        match op {
            Operation::Get { key } => self.execute(0, Blob::key(key), None),
            Operation::Put { key, value } => {
                self.execute(1, Blob::key(key), Some(Blob::value(value)))
            }
            Operation::Delete { key } => self.execute(2, Blob::key(key), None),
        }
    }

    pub(crate) fn binary(&mut self, body: &SharedPayload, mut reply: impl FnMut(AppliedValue)) {
        let mut reader = Reader {
            bytes: body.as_slice(),
            pos: 1,
        };
        for _ in 0..body.as_slice()[0] {
            let e = reader.next().expect("validated binary operation");
            let key = Blob::Shared(body.share(), e.key);
            let value = e.value.map(|range| Blob::Shared(body.share(), range));
            reply(self.execute(e.tag, key, value));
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
