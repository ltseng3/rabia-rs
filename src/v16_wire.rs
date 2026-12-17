//! Experimental versioned command bodies and result frames for V16 operations.
//!
//! The command body contains only ordered operations. Consensus identity may
//! cover its exact immutable bytes. Client-group identity, origin, admission,
//! and operation positions across split batches belong to the caller.

use crate::MAX_BATCH;
use crate::payload::SharedPayload;
use crate::v16_application::{Applied, Entry, Error, Limits, Operation, ReplyForm, Response, Span};
use std::borrow::Cow;
use std::ops::Range;

const COMMAND_MAGIC: [u8; 3] = *b"V16";
const REPLY_MAGIC: [u8; 3] = *b"R16";
pub(crate) const VERSION: u8 = 1;
const RANGE: u8 = 0;
const PUT: u8 = 1;
const DELETE: u8 = 2;
const ERROR: u8 = 3;
const EXACT: u8 = 0;
const HALF_OPEN: u8 = 1;
const FROM: u8 = 2;
const FIRST_FLAG: u8 = 1;
const SECOND_FLAG: u8 = 2;
const COMMAND_HEADER: usize = COMMAND_MAGIC.len() + 2;
// DeleteRange over one byte is the shortest legal command.
pub(crate) const MIN_COMMAND_BYTES: usize = COMMAND_HEADER + 2 + 1 + size_of::<u32>() + 1;
const FRAME_LENGTH: usize = size_of::<u32>();
// A Range has the largest fixed header: frame length, magic, version, outcome,
// revision, total count, more flag and returned-entry count.
const MAX_REPLY_FIXED: usize = FRAME_LENGTH + REPLY_MAGIC.len() + 1 + 1 + 8 + 8 + 1 + 4;
// The logical entry charge already includes its key, value and 24 metadata
// bytes. Encoding can add two length fields and a value presence flag.
const REPLY_ENTRY_OVERHEAD: usize = 4 + 4 + 1;

const _: () = assert!(MAX_BATCH <= u8::MAX as usize);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommandLimits {
    /// Includes the command header and all fields.
    pub batch_bytes: usize,
    pub operations: usize,
    /// Applies to keys and both interval endpoints.
    pub key_bytes: usize,
    pub value_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WireError {
    Truncated,
    Trailing,
    Malformed,
    UnsupportedVersion,
    InvalidCount,
    InvalidCommand,
    SizeLimit,
    OutputTooSmall,
    /// Local allocation refusal or unexpected reported capacity.
    Allocation,
}

#[cfg(test)]
std::thread_local! {
    static EXACT_VEC_FAILURE_AFTER: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn fail_exact_vec_after(successes: usize) {
    EXACT_VEC_FAILURE_AFTER.with(|slot| {
        assert!(slot.replace(Some(successes)).is_none());
    });
}

// Ordinary Rust resource guard, not a new Verus capacity specification.
// On an empty non-ZST Vec, request exactly count elements and reject
// reported allocator slack before materializing any elements. Callers
// must never push more than count. Allocator metadata/RSS are excluded.
pub(crate) fn exact_vec<T>(count: usize) -> Result<Vec<T>, WireError> {
    #[cfg(test)]
    if EXACT_VEC_FAILURE_AFTER.with(|slot| match slot.get() {
        Some(0) => {
            slot.set(None);
            true
        }
        Some(n) => {
            slot.set(Some(n - 1));
            false
        }
        None => false,
    }) {
        return Err(WireError::Allocation);
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| WireError::Allocation)?;
    if size_of::<T>() != 0 && values.capacity() != count {
        return Err(WireError::Allocation);
    }
    Ok(values)
}

enum SpanFields {
    Exact(Range<usize>),
    HalfOpen {
        start: Range<usize>,
        end: Range<usize>,
    },
    From(Range<usize>),
}

enum Fields<V> {
    Range {
        span: SpanFields,
        limit: i64,
        keys_only: bool,
        count_only: bool,
    },
    Put {
        key: Range<usize>,
        value: V,
        prev_kv: bool,
    },
    DeleteRange {
        span: SpanFields,
        prev_kv: bool,
    },
}

/// An immutable canonical command body and its validated operation layout.
pub struct CommandBatch {
    payload: SharedPayload,
    fields: Vec<Fields<SharedPayload>>,
}

impl CommandBatch {
    /// Serialize a single nonempty ordered batch. This format carries no
    /// unsupported etcd fields. Prefixes must first normalize to spans.
    pub fn encode(operations: &[Operation<'_>], limits: CommandLimits) -> Result<Self, WireError> {
        let count = checked_count(operations.len(), limits.operations)?;
        let length = operations.iter().try_fold(COMMAND_HEADER, |length, op| {
            let next = length
                .checked_add(operation_len(op, limits)?)
                .ok_or(WireError::SizeLimit)?;
            if next > limits.batch_bytes {
                return Err(WireError::SizeLimit);
            }
            Ok(next)
        })?;
        let mut bytes = exact_vec(length)?;
        push_bytes(&mut bytes, &COMMAND_MAGIC);
        push_bytes(&mut bytes, &[VERSION, count]);
        for op in operations {
            put_operation(&mut bytes, op);
        }
        if bytes.len() != length || bytes.capacity() != length {
            return Err(WireError::Allocation);
        }
        let payload =
            SharedPayload::from_vec(bytes, limits.batch_bytes).ok_or(WireError::SizeLimit)?;
        Self::decode(payload, limits)
    }

    /// Validate the entire existing payload before retaining any individual
    /// values. A transport must separately bound frame allocation at ingress.
    pub fn decode(payload: SharedPayload, limits: CommandLimits) -> Result<Self, WireError> {
        Self::decode_with_value_pool(payload, limits, None)
    }

    pub(crate) fn decode_with_value_pool(
        payload: SharedPayload,
        limits: CommandLimits,
        pool: Option<&std::sync::Arc<crate::byte_pool::BytePool>>,
    ) -> Result<Self, WireError> {
        let bytes = payload.as_slice();
        let (mut reader, count) = command_reader(bytes, limits)?;
        let count_usize = usize::from(count);
        // The parser bounds count by MAX_BATCH before any indexing. Raw
        // offsets are fixed stack scratch, never an extra heap allocation.
        // Validate the entire immutable body before retaining any values.
        let mut checked = [const { None }; MAX_BATCH];
        let mut index = 0;
        read_commands(&mut reader, count, limits, |fields| {
            checked[index] = Some(fields);
            index += 1;
        })?;
        let mut fields = exact_vec(count_usize)?;
        for field in checked.into_iter().take(count_usize) {
            fields.push(field.expect("validated command position").retain_value(
                bytes,
                limits.value_bytes,
                pool,
            )?);
        }
        Ok(Self { payload, fields })
    }

    pub fn payload(&self) -> &SharedPayload {
        &self.payload
    }

    /// In the original order. Keys and bounds borrow the canonical payload.
    /// Put values are independent immutable owners that the store can share.
    pub fn operations(&self) -> impl ExactSizeIterator<Item = Operation<'_>> {
        let bytes = self.payload.as_slice();
        self.fields.iter().map(|fields| fields.operation(bytes))
    }
}

impl SpanFields {
    fn span<'a>(&self, bytes: &'a [u8]) -> Span<'a> {
        match self {
            Self::Exact(key) => Span::Exact(&bytes[key.clone()]),
            Self::HalfOpen { start, end } => Span::HalfOpen {
                start: &bytes[start.clone()],
                end: Cow::Borrowed(&bytes[end.clone()]),
            },
            Self::From(start) => Span::From(&bytes[start.clone()]),
        }
    }
}

impl Fields<Range<usize>> {
    fn retain_value(
        self,
        bytes: &[u8],
        limit: usize,
        pool: Option<&std::sync::Arc<crate::byte_pool::BytePool>>,
    ) -> Result<Fields<SharedPayload>, WireError> {
        Ok(match self {
            Self::Range {
                span,
                limit,
                keys_only,
                count_only,
            } => Fields::Range {
                span,
                limit,
                keys_only,
                count_only,
            },
            Self::Put {
                key,
                value,
                prev_kv,
            } => Fields::Put {
                key,
                value: {
                    let input = &bytes[value];
                    if input.len() > limit {
                        return Err(WireError::SizeLimit);
                    }
                    // Reserve independent backing before constructing the Vec.
                    // No origin reply credit is needed on non-origin replicas.
                    let reservation = match pool {
                        Some(pool) => Some(pool.reserve(input.len()).ok_or(WireError::Allocation)?),
                        None => None,
                    };
                    let mut owned = exact_vec(input.len())?;
                    // Vec's public no-growth guarantee applies to push
                    // with spare capacity, not arbitrary bulk insertion.
                    for byte in input {
                        owned.push(*byte);
                    }
                    match reservation {
                        Some(reservation) => reservation
                            .publish_unique(owned)
                            .ok_or(WireError::Allocation)?,
                        None => {
                            SharedPayload::from_vec(owned, limit).ok_or(WireError::SizeLimit)?
                        }
                    }
                },
                prev_kv,
            },
            Self::DeleteRange { span, prev_kv } => Fields::DeleteRange { span, prev_kv },
        })
    }
}

impl Fields<SharedPayload> {
    fn operation<'a>(&'a self, bytes: &'a [u8]) -> Operation<'a> {
        match self {
            Self::Range {
                span,
                limit,
                keys_only,
                count_only,
            } => Operation::Range {
                span: span.span(bytes),
                limit: *limit,
                keys_only: *keys_only,
                count_only: *count_only,
            },
            Self::Put {
                key,
                value,
                prev_kv,
            } => Operation::Put {
                key: &bytes[key.clone()],
                value,
                prev_kv: *prev_kv,
            },
            Self::DeleteRange { span, prev_kv } => Operation::DeleteRange {
                span: span.span(bytes),
                prev_kv: *prev_kv,
            },
        }
    }
}

/// Validate a complete canonical body without allocating field owners or a
/// descriptor vector. The materializing decoder uses the same parser.
pub fn validate_command(bytes: &[u8], limits: CommandLimits) -> Result<usize, WireError> {
    let (mut reader, count) = command_reader(bytes, limits)?;
    read_commands(&mut reader, count, limits, |_| {})?;
    Ok(usize::from(count))
}

// Conservatively retain the old per-position accounting allowance for
// raw descriptors, now fixed stack scratch, plus the retained descriptor
// vector and raw reply forms. This is not a bound on thread stack size.
pub(crate) const fn command_position_scratch_bytes() -> usize {
    size_of::<Fields<Range<usize>>>() + size_of::<Fields<SharedPayload>>() + size_of::<ReplyForm>()
}

/// Complete validation precedes exposing shape descriptors. Fixed stack
/// storage avoids uncredited descriptor heap allocation before admission.
/// Only the prefix of length count is valid; the rest is ignored.
pub(crate) fn command_reply_forms(
    bytes: &[u8],
    limits: CommandLimits,
) -> Result<([ReplyForm; MAX_BATCH], usize), WireError> {
    let (mut reader, count) = command_reader(bytes, limits)?;
    let mut forms = [ReplyForm::Put { prev_kv: false }; MAX_BATCH];
    let mut index = 0;
    read_commands(&mut reader, count, limits, |fields| {
        forms[index] = match fields {
            Fields::Range {
                span,
                limit,
                keys_only,
                count_only,
            } => ReplyForm::Range {
                exact: matches!(span, SpanFields::Exact(_)),
                limit,
                keys_only,
                count_only,
            },
            Fields::Put { prev_kv, .. } => ReplyForm::Put { prev_kv },
            Fields::DeleteRange { span, prev_kv } => ReplyForm::DeleteRange {
                exact: matches!(span, SpanFields::Exact(_)),
                prev_kv,
            },
        };
        index += 1;
    })?;
    Ok((forms, index))
}

fn command_reader(bytes: &[u8], limits: CommandLimits) -> Result<(Reader<'_>, u8), WireError> {
    if bytes.len() > limits.batch_bytes {
        return Err(WireError::SizeLimit);
    }
    let mut reader = Reader { bytes, position: 0 };
    if reader.array::<3>()? != COMMAND_MAGIC {
        return Err(WireError::Malformed);
    }
    if reader.byte()? != VERSION {
        return Err(WireError::UnsupportedVersion);
    }
    let count = checked_count(usize::from(reader.byte()?), limits.operations)?;
    Ok((reader, count))
}

fn read_commands(
    reader: &mut Reader<'_>,
    count: u8,
    limits: CommandLimits,
    mut visit: impl FnMut(Fields<Range<usize>>),
) -> Result<(), WireError> {
    for _ in 0..count {
        visit(reader.operation(limits)?);
    }
    if reader.position != reader.bytes.len() {
        return Err(WireError::Trailing);
    }
    Ok(())
}

/// Position in the original admission window, not a consensus identity.
/// A router must carry the original credit and recipient for this position.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SourcePosition {
    pub(crate) group: usize,
    pub(crate) offset: usize,
}

#[derive(Clone, Copy)]
struct ChunkBounds {
    start: usize,
    end: usize,
    bytes: usize,
}

/// Bounded, allocation-free plan over immutable validated input groups.
/// Planning does not bind identities, move credits or publish consensus work.
#[allow(dead_code)]
pub(crate) struct RepackPlan<'a> {
    operations: [&'a [u8]; MAX_BATCH],
    positions: [SourcePosition; MAX_BATCH],
    chunks: [ChunkBounds; MAX_BATCH],
    count: usize,
    chunk_count: usize,
    policy: CommandLimits,
}

#[allow(dead_code)]
pub(crate) struct RepackChunk<'a> {
    operations: &'a [&'a [u8]],
    positions: &'a [SourcePosition],
    bytes: usize,
    policy: CommandLimits,
}

#[allow(dead_code)]
impl<'a> RepackPlan<'a> {
    /// Each source is checked against the negotiated policy. The output caps
    /// may only be stricter. Total operations in one planning window are
    /// bounded by MAX_BATCH even when several original groups are supplied.
    pub(crate) fn build(
        sources: &[&'a [u8]],
        policy: CommandLimits,
        max_operations: usize,
        max_bytes: usize,
    ) -> Result<Self, WireError> {
        checked_count(max_operations, policy.operations)?;
        if sources.is_empty() || sources.len() > MAX_BATCH {
            return Err(WireError::InvalidCount);
        }
        if !(MIN_COMMAND_BYTES..=policy.batch_bytes).contains(&max_bytes) {
            return Err(WireError::SizeLimit);
        }
        let mut plan = Self {
            operations: [&[]; MAX_BATCH],
            positions: [SourcePosition {
                group: 0,
                offset: 0,
            }; MAX_BATCH],
            chunks: [ChunkBounds {
                start: 0,
                end: 0,
                bytes: 0,
            }; MAX_BATCH],
            count: 0,
            chunk_count: 0,
            policy,
        };
        for (group, source) in sources.iter().enumerate() {
            let (mut reader, count) = command_reader(source, policy)?;
            let count = usize::from(count);
            if count > MAX_BATCH - plan.count {
                return Err(WireError::InvalidCount);
            }
            for offset in 0..count {
                let start = reader.position;
                reader.operation(policy)?;
                plan.operations[plan.count] = &source[start..reader.position];
                plan.positions[plan.count] = SourcePosition { group, offset };
                plan.count += 1;
            }
            if reader.position != source.len() {
                return Err(WireError::Trailing);
            }
        }

        // Preserve the flattened order, cutting only between complete
        // operations. A single operation that cannot fit is a pre-order error.
        let mut start = 0;
        let mut bytes = COMMAND_HEADER;
        for index in 0..plan.count {
            let length = plan.operations[index].len();
            if length > max_bytes - COMMAND_HEADER {
                return Err(WireError::SizeLimit);
            }
            if index - start == max_operations || length > max_bytes - bytes {
                plan.chunks[plan.chunk_count] = ChunkBounds {
                    start,
                    end: index,
                    bytes,
                };
                plan.chunk_count += 1;
                start = index;
                bytes = COMMAND_HEADER;
            }
            bytes += length;
        }
        plan.chunks[plan.chunk_count] = ChunkBounds {
            start,
            end: plan.count,
            bytes,
        };
        plan.chunk_count += 1;
        Ok(plan)
    }

    pub(crate) fn chunks(&self) -> impl ExactSizeIterator<Item = RepackChunk<'_>> {
        self.chunks[..self.chunk_count]
            .iter()
            .map(|bounds| RepackChunk {
                operations: &self.operations[bounds.start..bounds.end],
                positions: &self.positions[bounds.start..bounds.end],
                bytes: bounds.bytes,
                policy: self.policy,
            })
    }
}

#[allow(dead_code)]
impl RepackChunk<'_> {
    pub(crate) fn required_bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn positions(&self) -> &[SourcePosition] {
        self.positions
    }

    /// Write into exact caller-owned, pre-reserved storage. Only the header
    /// is synthesized; each operation's entire original bytes are copied.
    /// The caller cannot publish any chunk until all allocations and the
    /// original position/credit mapping have succeeded.
    pub(crate) fn write_into(&self, out: &mut [u8]) -> Result<(), WireError> {
        if out.len() < self.bytes {
            return Err(WireError::OutputTooSmall);
        }
        if out.len() != self.bytes {
            return Err(WireError::SizeLimit);
        }
        out[..COMMAND_MAGIC.len()].copy_from_slice(&COMMAND_MAGIC);
        out[COMMAND_MAGIC.len()] = VERSION;
        out[COMMAND_MAGIC.len() + 1] =
            checked_count(self.operations.len(), self.policy.operations)?;
        let mut cursor = COMMAND_HEADER;
        for operation in self.operations {
            let end = cursor + operation.len();
            out[cursor..end].copy_from_slice(operation);
            cursor = end;
        }
        if cursor != out.len() || validate_command(out, self.policy)? != self.positions.len() {
            return Err(WireError::InvalidCommand);
        }
        Ok(())
    }
}

fn checked_count(count: usize, limit: usize) -> Result<u8, WireError> {
    if count == 0 || count > limit || count > MAX_BATCH {
        return Err(WireError::InvalidCount);
    }
    Ok(count as u8)
}

fn field_len(bytes: &[u8], limit: usize, nonempty: bool) -> Result<usize, WireError> {
    if nonempty && bytes.is_empty() {
        return Err(WireError::InvalidCommand);
    }
    if bytes.len() > limit || u32::try_from(bytes.len()).is_err() {
        return Err(WireError::SizeLimit);
    }
    bytes.len().checked_add(4).ok_or(WireError::SizeLimit)
}

fn span_len(span: &Span<'_>, limit: usize) -> Result<usize, WireError> {
    let (start, end) = match span {
        Span::Exact(key) | Span::From(key) => (*key, None),
        Span::HalfOpen { start, end } => (*start, Some(end.as_ref())),
    };
    let end = end.map_or(Ok(0), |end| field_len(end, limit, false))?;
    field_len(start, limit, true)?
        .checked_add(1)
        .and_then(|length| length.checked_add(end))
        .ok_or(WireError::SizeLimit)
}

fn operation_len(operation: &Operation<'_>, limits: CommandLimits) -> Result<usize, WireError> {
    let body = match operation {
        Operation::Range { span, limit, .. } => {
            if *limit < 0 {
                return Err(WireError::InvalidCommand);
            }
            span_len(span, limits.key_bytes)?.checked_add(8)
        }
        Operation::Put { key, value, .. } => field_len(key, limits.key_bytes, true)?
            .checked_add(field_len(value.as_slice(), limits.value_bytes, false)?),
        Operation::DeleteRange { span, .. } => Some(span_len(span, limits.key_bytes)?),
    };
    body.and_then(|length| length.checked_add(2))
        .ok_or(WireError::SizeLimit)
}

// Command length is computed before allocating. Single push with spare
// capacity has the documented no-growth guarantee.
fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    for byte in bytes {
        out.push(*byte);
    }
}

fn put_field(out: &mut Vec<u8>, bytes: &[u8]) {
    push_bytes(out, &(bytes.len() as u32).to_be_bytes());
    push_bytes(out, bytes);
}

fn put_span(out: &mut Vec<u8>, span: &Span<'_>) {
    match span {
        Span::Exact(key) => {
            out.push(EXACT);
            put_field(out, key);
        }
        Span::HalfOpen { start, end } => {
            out.push(HALF_OPEN);
            put_field(out, start);
            put_field(out, end);
        }
        Span::From(start) => {
            out.push(FROM);
            put_field(out, start);
        }
    }
}

fn put_operation(out: &mut Vec<u8>, operation: &Operation<'_>) {
    match operation {
        Operation::Range {
            span,
            limit,
            keys_only,
            count_only,
        } => {
            let flags = u8::from(*keys_only) | (u8::from(*count_only) << 1);
            push_bytes(out, &[RANGE, flags]);
            push_bytes(out, &limit.to_be_bytes());
            put_span(out, span);
        }
        Operation::Put {
            key,
            value,
            prev_kv,
        } => {
            push_bytes(out, &[PUT, u8::from(*prev_kv)]);
            put_field(out, key);
            put_field(out, value.as_slice());
        }
        Operation::DeleteRange { span, prev_kv } => {
            push_bytes(out, &[DELETE, u8::from(*prev_kv)]);
            put_span(out, span);
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl Reader<'_> {
    fn take(&mut self, length: usize) -> Result<Range<usize>, WireError> {
        let end = self
            .position
            .checked_add(length)
            .filter(|&end| end <= self.bytes.len())
            .ok_or(WireError::Truncated)?;
        let field = self.position..end;
        self.position = end;
        Ok(field)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let field = self.take(N)?;
        Ok(self.bytes[field].try_into().unwrap())
    }

    fn byte(&mut self) -> Result<u8, WireError> {
        Ok(self.array::<1>()?[0])
    }

    fn field(&mut self, limit: usize, nonempty: bool) -> Result<Range<usize>, WireError> {
        let length =
            usize::try_from(u32::from_be_bytes(self.array()?)).map_err(|_| WireError::SizeLimit)?;
        if length > limit {
            return Err(WireError::SizeLimit);
        }
        if nonempty && length == 0 {
            return Err(WireError::InvalidCommand);
        }
        self.take(length)
    }

    fn span(&mut self, limit: usize) -> Result<SpanFields, WireError> {
        match self.byte()? {
            EXACT => Ok(SpanFields::Exact(self.field(limit, true)?)),
            HALF_OPEN => Ok(SpanFields::HalfOpen {
                start: self.field(limit, true)?,
                end: self.field(limit, false)?,
            }),
            FROM => Ok(SpanFields::From(self.field(limit, true)?)),
            _ => Err(WireError::Malformed),
        }
    }

    fn flags(&mut self, supported: u8) -> Result<u8, WireError> {
        let flags = self.byte()?;
        if flags & !supported != 0 {
            return Err(WireError::Malformed);
        }
        Ok(flags)
    }

    fn operation(&mut self, limits: CommandLimits) -> Result<Fields<Range<usize>>, WireError> {
        match self.byte()? {
            RANGE => {
                let flags = self.flags(FIRST_FLAG | SECOND_FLAG)?;
                let limit = i64::from_be_bytes(self.array()?);
                if limit < 0 {
                    return Err(WireError::InvalidCommand);
                }
                Ok(Fields::Range {
                    span: self.span(limits.key_bytes)?,
                    limit,
                    keys_only: flags & FIRST_FLAG != 0,
                    count_only: flags & SECOND_FLAG != 0,
                })
            }
            PUT => Ok(Fields::Put {
                prev_kv: self.flags(FIRST_FLAG)? != 0,
                key: self.field(limits.key_bytes, true)?,
                value: self.field(limits.value_bytes, false)?,
            }),
            DELETE => Ok(Fields::DeleteRange {
                prev_kv: self.flags(FIRST_FLAG)? != 0,
                span: self.span(limits.key_bytes)?,
            }),
            _ => Err(WireError::Malformed),
        }
    }
}

/// A conservative upper bound on one encoded result, including framing.
/// Derive the reservation from the same policy that applies the operation.
/// `None` means the bound cannot fit the format or the host integer width.
pub fn reply_max_bytes(limits: Limits) -> Option<usize> {
    // Every scan output entry comes from a scanned key. A Put may instead
    // return one previous entry without consuming the scan limit.
    let overhead = limits
        .scan_entries
        .max(1)
        .checked_mul(REPLY_ENTRY_OVERHEAD)?;
    let size = MAX_REPLY_FIXED
        .checked_add(overhead)?
        .checked_add(limits.response_bytes)?;
    u32::try_from(size - FRAME_LENGTH).ok()?;
    Some(size)
}

/// Exact framed length, computed by the executable verified sizing kernel.
pub fn encoded_reply_len(result: &Result<Applied, Error>) -> Result<usize, WireError> {
    crate::v16_application::reply_encoded_len(result).ok_or(WireError::SizeLimit)
}

/// Encode one positional result into caller-owned bounded storage. The
/// success length includes its u32 length prefix, which counts just the body.
/// Changes stay with the application. On error the output is scratch and
/// must not be sent. The caller still owns the original applied result.
pub fn encode_reply(result: &Result<Applied, Error>, out: &mut [u8]) -> Result<usize, WireError> {
    let mut writer = ReplyWriter { out, used: 0 };
    writer.write(&[0; FRAME_LENGTH])?;
    writer.write(&REPLY_MAGIC)?;
    writer.write(&[VERSION])?;
    match result {
        Ok(Applied {
            revision, response, ..
        }) => match response {
            Response::Range {
                entries,
                count,
                more,
            } => {
                writer.header(RANGE, *revision)?;
                writer.count(*count)?;
                writer.write(&[u8::from(*more)])?;
                writer.entries(entries)?;
            }
            Response::Put { previous } => {
                writer.header(PUT, *revision)?;
                writer.write(&[u8::from(previous.is_some())])?;
                if let Some(entry) = previous {
                    writer.entry(entry)?;
                }
            }
            Response::DeleteRange { deleted, previous } => {
                writer.header(DELETE, *revision)?;
                writer.count(*deleted)?;
                writer.entries(previous)?;
            }
        },
        Err(error) => writer.write(&[ERROR, error_code(*error)])?,
    }
    let body = u32::try_from(writer.used - FRAME_LENGTH).map_err(|_| WireError::SizeLimit)?;
    writer.out[..FRAME_LENGTH].copy_from_slice(&body.to_be_bytes());
    Ok(writer.used)
}

fn error_code(error: Error) -> u8 {
    match error {
        Error::EmptyKey => 0,
        Error::InvalidSpan => 1,
        Error::InvalidLimit => 2,
        Error::CounterExhausted => 3,
        Error::ScanLimit => 4,
        Error::DeleteLimit => 5,
        Error::ResponseLimit => 6,
        Error::ChangeLimit => 7,
    }
}

struct ReplyWriter<'a> {
    out: &'a mut [u8],
    used: usize,
}

impl ReplyWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> Result<(), WireError> {
        let end = self
            .used
            .checked_add(bytes.len())
            .ok_or(WireError::OutputTooSmall)?;
        self.out
            .get_mut(self.used..end)
            .ok_or(WireError::OutputTooSmall)?
            .copy_from_slice(bytes);
        self.used = end;
        Ok(())
    }

    fn header(&mut self, outcome: u8, revision: i64) -> Result<(), WireError> {
        self.write(&[outcome])?;
        self.write(&revision.to_be_bytes())
    }

    fn count(&mut self, count: usize) -> Result<(), WireError> {
        let count = u64::try_from(count).map_err(|_| WireError::SizeLimit)?;
        self.write(&count.to_be_bytes())
    }

    fn field(&mut self, bytes: &[u8]) -> Result<(), WireError> {
        let length = u32::try_from(bytes.len()).map_err(|_| WireError::SizeLimit)?;
        self.write(&length.to_be_bytes())?;
        self.write(bytes)
    }

    fn entries(&mut self, entries: &[Entry]) -> Result<(), WireError> {
        let count = u32::try_from(entries.len()).map_err(|_| WireError::SizeLimit)?;
        self.write(&count.to_be_bytes())?;
        for entry in entries {
            self.entry(entry)?;
        }
        Ok(())
    }

    fn entry(&mut self, entry: &Entry) -> Result<(), WireError> {
        self.field(&entry.key)?;
        self.write(&[u8::from(entry.value.is_some())])?;
        if let Some(value) = &entry.value {
            self.field(value.as_slice())?;
        }
        self.write(&entry.create_revision.to_be_bytes())?;
        self.write(&entry.mod_revision.to_be_bytes())?;
        self.write(&entry.version.to_be_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: CommandLimits = CommandLimits {
        batch_bytes: 100,
        operations: 4,
        key_bytes: 3,
        value_bytes: 3,
    };

    fn payload(bytes: &[u8]) -> SharedPayload {
        SharedPayload::from_vec(bytes.to_vec(), bytes.len()).unwrap()
    }

    #[test]
    fn repack_preserves_exact_bytes_and_source_positions() {
        let x = payload(b"x");
        let y = payload(b"y");
        let operations = [
            Operation::Put {
                key: b"a",
                value: &x,
                prev_kv: false,
            },
            Operation::Put {
                key: b"b",
                value: &y,
                prev_kv: true,
            },
            Operation::Range {
                span: Span::From(b"a"),
                limit: 1,
                keys_only: true,
                count_only: false,
            },
            Operation::DeleteRange {
                span: Span::Exact(b"b"),
                prev_kv: true,
            },
        ];
        let first = CommandBatch::encode(&operations[..3], LIMITS).unwrap();
        let second = CommandBatch::encode(&operations[3..], LIMITS).unwrap();
        let sources = [first.payload().as_slice(), second.payload().as_slice()];
        let plan = RepackPlan::build(&sources, LIMITS, 2, LIMITS.batch_bytes).unwrap();
        let chunks: Vec<_> = plan.chunks().collect();
        assert_eq!(chunks.len(), 2);
        let expected_positions = [
            [
                SourcePosition {
                    group: 0,
                    offset: 0,
                },
                SourcePosition {
                    group: 0,
                    offset: 1,
                },
            ],
            [
                SourcePosition {
                    group: 0,
                    offset: 2,
                },
                SourcePosition {
                    group: 1,
                    offset: 0,
                },
            ],
        ];
        for (index, chunk) in chunks.iter().enumerate() {
            assert_eq!(chunk.positions(), &expected_positions[index]);
            let mut bytes = vec![0; chunk.required_bytes()];
            chunk.write_into(&mut bytes).unwrap();
            let expected =
                CommandBatch::encode(&operations[index * 2..index * 2 + 2], LIMITS).unwrap();
            assert_eq!(bytes, expected.payload().as_slice());
        }

        let single_bytes = CommandBatch::encode(&operations[..1], LIMITS)
            .unwrap()
            .payload()
            .as_slice()
            .len();
        let second_bytes = CommandBatch::encode(&operations[1..2], LIMITS)
            .unwrap()
            .payload()
            .as_slice()
            .len();
        let read_bytes = CommandBatch::encode(&operations[2..3], LIMITS)
            .unwrap()
            .payload()
            .as_slice()
            .len();
        let delete_bytes = CommandBatch::encode(&operations[3..], LIMITS)
            .unwrap()
            .payload()
            .as_slice()
            .len();
        let byte_cap = single_bytes
            .max(second_bytes)
            .max(read_bytes)
            .max(delete_bytes);
        let by_bytes = RepackPlan::build(&sources, LIMITS, 4, byte_cap).unwrap();
        assert_eq!(
            by_bytes
                .chunks()
                .map(|chunk| chunk.positions().len())
                .sum::<usize>(),
            4
        );
        assert!(
            by_bytes
                .chunks()
                .all(|chunk| chunk.required_bytes() <= byte_cap)
        );
        assert!(matches!(
            RepackPlan::build(&sources, LIMITS, 4, MIN_COMMAND_BYTES),
            Err(WireError::SizeLimit)
        ));
        let mut invalid = second.payload().as_slice().to_vec();
        invalid.push(0);
        assert!(matches!(
            RepackPlan::build(&[sources[0], &invalid], LIMITS, 2, LIMITS.batch_bytes),
            Err(WireError::Trailing)
        ));
        assert!(matches!(
            RepackPlan::build(&[sources[1]; MAX_BATCH + 1], LIMITS, 2, LIMITS.batch_bytes),
            Err(WireError::InvalidCount)
        ));
    }

    #[test]
    fn command_golden_bytes_and_round_trip() {
        let value = payload(&[]);
        let operations = [
            Operation::Put {
                key: b"\0\xff",
                value: &value,
                prev_kv: true,
            },
            Operation::Range {
                span: Span::HalfOpen {
                    start: b"\xff",
                    end: Cow::Borrowed(b"\0"),
                },
                limit: i64::MAX,
                keys_only: true,
                count_only: true,
            },
            Operation::DeleteRange {
                span: Span::From(b"\xff"),
                prev_kv: false,
            },
        ];
        let batch = CommandBatch::encode(&operations, LIMITS).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            b'V', b'1', b'6', 1, 3,
            1, 1, 0, 0, 0, 2, 0, 255, 0, 0, 0, 0,
            0, 3, 127, 255, 255, 255, 255, 255, 255, 255,
            1, 0, 0, 0, 1, 255, 0, 0, 0, 1, 0,
            2, 0, 2, 0, 0, 0, 1, 255,
        ];
        assert_eq!(batch.payload().as_slice(), expected);
        let decoded = CommandBatch::decode(payload(expected), LIMITS).unwrap();
        let operations: Vec<_> = decoded.operations().collect();
        let encoded = CommandBatch::encode(&operations, LIMITS).unwrap();
        assert!(encoded.payload().exact_eq(batch.payload()));
        assert!(
            matches!(&operations[0], Operation::Put { value, .. } if value.as_slice().is_empty())
        );
    }

    #[test]
    fn capped_codec_rejects_noncanonical_or_incomplete_commands() {
        let op = Operation::Range {
            span: Span::Exact(b"abc"),
            limit: 0,
            keys_only: false,
            count_only: false,
        };
        let batch = CommandBatch::encode(&[op], LIMITS).unwrap();
        let bytes = batch.payload().as_slice();
        assert_eq!(validate_command(bytes, LIMITS), Ok(1));
        for length in 0..bytes.len() {
            assert_eq!(
                validate_command(&bytes[..length], LIMITS),
                Err(WireError::Truncated)
            );
            assert!(matches!(
                CommandBatch::decode(payload(&bytes[..length]), LIMITS),
                Err(WireError::Truncated)
            ));
        }
        for (offset, byte, error) in [
            (0, 0, WireError::Malformed),
            (3, 2, WireError::UnsupportedVersion),
            (4, 0, WireError::InvalidCount),
            (4, 255, WireError::InvalidCount),
            (5, 255, WireError::Malformed),
            (6, 4, WireError::Malformed),
            (7, 255, WireError::InvalidCommand),
            (15, 3, WireError::Malformed),
            (16, 255, WireError::SizeLimit),
            (19, 0, WireError::InvalidCommand),
        ] {
            let mut corrupted = bytes.to_vec();
            corrupted[offset] = byte;
            assert_eq!(validate_command(&corrupted, LIMITS), Err(error));
            assert!(matches!(
                CommandBatch::decode(payload(&corrupted), LIMITS),
                Err(actual) if actual == error
            ));
        }
        let mut trailing = bytes.to_vec();
        trailing.push(0);
        assert_eq!(
            validate_command(&trailing, LIMITS),
            Err(WireError::Trailing)
        );
        assert!(matches!(
            CommandBatch::decode(payload(&trailing), LIMITS),
            Err(WireError::Trailing)
        ));
        let limits = CommandLimits {
            batch_bytes: bytes.len(),
            ..LIMITS
        };
        let operations: Vec<_> = batch.operations().collect();
        assert!(CommandBatch::encode(&operations, limits).is_ok());
        let tighter = CommandLimits {
            batch_bytes: bytes.len() - 1,
            ..limits
        };
        assert!(matches!(
            CommandBatch::encode(&operations, tighter),
            Err(WireError::SizeLimit)
        ));
        assert!(matches!(
            CommandBatch::decode(payload(bytes), tighter),
            Err(WireError::SizeLimit)
        ));
    }

    #[test]
    fn decoder_validates_trailing_bytes_before_allocating_retained_fields() {
        let value = payload(b"v");
        let command = CommandBatch::encode(
            &[Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            }],
            LIMITS,
        )
        .unwrap();
        let mut malformed = command.payload().as_slice().to_vec();
        malformed.push(0);
        // Create the malformed immutable input before arming the allocation
        // control. Even its valid Put prefix must not retain backing.
        let malformed = payload(&malformed);
        let pool = crate::byte_pool::BytePool::new_unique(crate::byte_pool::BODY_OVERHEAD + 1);
        fail_exact_vec_after(0);
        assert!(matches!(
            CommandBatch::decode_with_value_pool(malformed, LIMITS, Some(&pool)),
            Err(WireError::Trailing)
        ));
        assert_eq!(pool.charged(), 0);
        // The allocation failure must still be armed after malformed input.
        assert!(matches!(
            CommandBatch::decode_with_value_pool(command.payload().share(), LIMITS, Some(&pool)),
            Err(WireError::Allocation)
        ));
        assert_eq!(pool.charged(), 0);
        let decoded =
            CommandBatch::decode_with_value_pool(command.payload().share(), LIMITS, Some(&pool))
                .unwrap();
        assert_eq!(decoded.operations().len(), 1);
        assert_eq!(pool.charged(), crate::byte_pool::BODY_OVERHEAD + 1);
    }

    #[test]
    fn decoder_accepts_full_batch_without_parsed_descriptor_heap_allocation() {
        let limits = CommandLimits {
            batch_bytes: MAX_BATCH * 32,
            operations: MAX_BATCH,
            ..LIMITS
        };
        let operations: [_; MAX_BATCH] = std::array::from_fn(|_| Operation::Range {
            span: Span::Exact(b"a"),
            limit: 0,
            keys_only: false,
            count_only: true,
        });
        let command = CommandBatch::encode(&operations, limits).unwrap();
        // One allocation for the retained layout is sufficient, including
        // at the maximum legal command count. The old decoder needed two.
        fail_exact_vec_after(1);
        let decoded = CommandBatch::decode(command.payload().share(), limits).unwrap();
        assert_eq!(decoded.operations().len(), MAX_BATCH);
        assert!(matches!(exact_vec::<u8>(1), Err(WireError::Allocation)));
        assert!(decoded.operations().all(|op| matches!(
            op,
            Operation::Range {
                span: Span::Exact(b"a"),
                limit: 0,
                keys_only: false,
                count_only: true,
            }
        )));
    }

    #[test]
    fn command_limits_bound_each_field_and_decoded_put_value_outlives_the_batch() {
        use crate::v16_application::Application;

        let limits = CommandLimits {
            batch_bytes: 18,
            operations: 1,
            key_bytes: 1,
            value_bytes: 2,
        };
        let value = payload(b"\0\xff");
        let put = |key| Operation::Put {
            key,
            value: &value,
            prev_kv: false,
        };
        let batch = CommandBatch::encode(&[put(b"a")], limits).unwrap();
        assert_eq!(batch.payload().as_slice().len(), limits.batch_bytes);
        assert!(matches!(
            CommandBatch::encode(&[put(b"")], limits),
            Err(WireError::InvalidCommand)
        ));
        assert!(matches!(
            CommandBatch::encode(&[put(b"ab")], limits),
            Err(WireError::SizeLimit)
        ));
        assert!(matches!(
            CommandBatch::encode(&[put(b"a"), put(b"b")], limits),
            Err(WireError::InvalidCount)
        ));
        let smaller_value = CommandLimits {
            value_bytes: 1,
            ..limits
        };
        assert!(matches!(
            CommandBatch::encode(&[put(b"a")], smaller_value),
            Err(WireError::SizeLimit)
        ));
        assert!(matches!(
            CommandBatch::decode(batch.payload().share(), smaller_value),
            Err(WireError::SizeLimit)
        ));

        let mut app = Application::new(Limits {
            scan_entries: 1,
            delete_entries: 1,
            response_bytes: 27,
            change_bytes: 27,
        });
        let decoded = CommandBatch::decode(batch.payload().share(), limits).unwrap();
        drop(batch);
        app.apply(decoded.operations().next().unwrap()).unwrap();
        drop(decoded);
        let applied = app
            .apply(Operation::Range {
                span: Span::Exact(b"a"),
                limit: 0,
                keys_only: false,
                count_only: false,
            })
            .unwrap();
        let Response::Range { entries, .. } = applied.response else {
            panic!("expected range result");
        };
        assert_eq!(entries[0].value.as_ref().unwrap().as_slice(), b"\0\xff");
    }

    #[test]
    fn reply_codec_bounds_applied_results_and_keeps_keys_only_distinct_from_empty() {
        use crate::v16_application::Application;

        let limits = Limits {
            scan_entries: 1,
            delete_entries: 1,
            response_bytes: 25,
            change_bytes: 50,
        };
        let mut app = Application::new(limits);
        let empty = payload(&[]);
        let put = |prev_kv| Operation::Put {
            key: b"a",
            value: &empty,
            prev_kv,
        };
        let range = |keys_only| Operation::Range {
            span: Span::Exact(b"a"),
            limit: 0,
            keys_only,
            count_only: false,
        };
        let bound = reply_max_bytes(limits).unwrap();
        let mut out = vec![0; bound];
        assert!(encode_reply(&app.apply(put(false)), &mut out).is_ok());
        let full = app.apply(range(false));
        let len = encode_reply(&full, &mut out).unwrap();
        assert_eq!(len, bound);
        assert_eq!(&out[..9], &[0, 0, 0, 60, b'R', b'1', b'6', VERSION, RANGE]);
        assert_eq!(&out[30..40], &[0, 0, 0, 1, b'a', 1, 0, 0, 0, 0]);
        assert_eq!(
            encode_reply(&full, &mut out[..len - 1]),
            Err(WireError::OutputTooSmall)
        );

        let keys = app.apply(range(true));
        let len = encode_reply(&keys, &mut out).unwrap();
        assert_eq!(len, bound - 4);
        assert_eq!(&out[30..36], &[0, 0, 0, 1, b'a', 0]);
        assert!(encode_reply(&app.apply(put(true)), &mut out).is_ok());
        assert!(
            encode_reply(
                &app.apply(Operation::DeleteRange {
                    span: Span::Exact(b"a"),
                    prev_kv: true,
                }),
                &mut out
            )
            .is_ok()
        );

        let len = encode_reply(&Err(Error::ChangeLimit), &mut out).unwrap();
        assert_eq!(
            &out[..len],
            &[0, 0, 0, 6, b'R', b'1', b'6', VERSION, ERROR, 7]
        );
        assert!(
            reply_max_bytes(Limits {
                response_bytes: usize::MAX,
                ..limits
            })
            .is_none()
        );
    }
}
