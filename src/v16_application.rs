//! Experimental sequential current-state application for normalized byte operations.
//! The server does not dispatch commands to this module.
#![allow(unexpected_cfgs)] // verus_keep_ghost selects the standalone kernel proof.

use crate::application_order::{ApplicationOrder, Install};
pub use crate::application_slot::SlotError;
use crate::batch_id::BatchId;
use crate::payload::SharedPayload;
use crate::v16_index::{ByteIndex, ByteRange, bytes_lt, key_bytes, own_key, share_key};
use crate::v16_limits::{charge_entry, next_counter};
#[cfg(not(verus_keep_ghost))]
use crate::{MAX_BATCH, Slot};
use std::borrow::Cow;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Span<'a> {
    Exact(&'a [u8]),
    HalfOpen { start: &'a [u8], end: Cow<'a, [u8]> },
    From(&'a [u8]),
}

impl<'a> Span<'a> {
    pub closed spec fn model(&self) -> crate::v16_application_model::Span {
        match self {
            Self::Exact(start) => crate::v16_application_model::Span { start: start@, end: None, unbounded: false },
            Self::HalfOpen { start, end } => crate::v16_application_model::Span { start: start@, end: Some(end@), unbounded: false },
            Self::From(start) => crate::v16_application_model::Span { start: start@, end: None, unbounded: true },
        }
    }

    fn start(&self) -> (out: &[u8])
        ensures out@ == self.model().start,
    {
        match self {
            Self::Exact(start) | Self::HalfOpen { start, .. } | Self::From(start) => start,
        }
    }
}

// Keep the Cow's view available for the verified borrow-to-slice projection.
#[allow(clippy::ptr_arg)]
fn end_bytes<'b>(end: &'b Cow<'_, [u8]>) -> (out: &'b [u8])
    ensures out@ == end@,
{
    match end {
        Cow::Borrowed(bytes) => bytes,
        Cow::Owned(bytes) => bytes.as_slice(),
    }
}

impl<'a> Span<'a> {
    /// Normalize an unsigned-byte prefix to an interval.
    pub fn prefix(prefix: &'a [u8]) -> (out: Result<Self, Error>)
        ensures match out {
            Ok(span) => crate::v16_application_model::span_valid(span.model())
                && forall|key: Seq<u8>| crate::v16_prefix::starts_with(key, prefix@)
                    == #[trigger] crate::v16_application_model::in_span(span.model(), key),
            Err(error) => error is InvalidSpan && prefix@.len() == 0,
        },
    {
        if prefix.is_empty() {
            return Err(Error::InvalidSpan);
        }
        let upper = crate::v16_prefix::prefix_end(prefix);
        let ghost bound = crate::v16_prefix::upper_view(upper);
        let span = match upper {
            None => Self::From(prefix),
            Some(end) => Self::HalfOpen { start: prefix, end: Cow::Owned(end) },
        };
        proof {
            assert forall|key: Seq<u8>|
                crate::v16_index::key_in(key, prefix@, bound)
                == #[trigger] crate::v16_application_model::in_span(span.model(), key) by {
                assert(crate::v16_index::lex_lt(prefix@, key) == crate::v16_application_model::lex_lt(prefix@, key));
                if let Some(end) = bound {
                    assert(crate::v16_index::lex_lt(key, end) == crate::v16_application_model::lex_lt(key, end));
                }
            };
        }
        Ok(span)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    pub scan_entries: usize,
    pub delete_entries: usize,
    pub response_bytes: usize,
    pub change_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    EmptyKey,
    InvalidSpan,
    InvalidLimit,
    CounterExhausted,
    ScanLimit,
    DeleteLimit,
    ResponseLimit,
    ChangeLimit,
}

pub enum Operation<'a> {
    Range {
        span: Span<'a>,
        limit: i64,
        keys_only: bool,
        count_only: bool,
    },
    Put {
        key: &'a [u8],
        value: &'a SharedPayload,
        prev_kv: bool,
    },
    DeleteRange {
        span: Span<'a>,
        prev_kv: bool,
    },
}

// Application-only representation. Transport SharedPayload and its weak
// backing-owner accounting are intentionally unchanged.
pub(crate) const INLINE_VALUE_CAPACITY: usize = 8;

// The length is structurally bounded; no verifier invariant attribute
// or unchecked representation invariant is required.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InlineLength {
    N0,
    N1,
    N2,
    N3,
    N4,
    N5,
    N6,
    N7,
    N8,
}

impl InlineLength {
    spec fn count(&self) -> nat {
        match self {
            Self::N0 => 0nat,
            Self::N1 => 1nat,
            Self::N2 => 2nat,
            Self::N3 => 3nat,
            Self::N4 => 4nat,
            Self::N5 => 5nat,
            Self::N6 => 6nat,
            Self::N7 => 7nat,
            Self::N8 => 8nat,
        }
    }

    fn new(len: usize) -> (out: Self)
        requires len <= INLINE_VALUE_CAPACITY,
        ensures out.count() == len,
    {
        match len {
            0 => Self::N0,
            1 => Self::N1,
            2 => Self::N2,
            3 => Self::N3,
            4 => Self::N4,
            5 => Self::N5,
            6 => Self::N6,
            7 => Self::N7,
            8 => Self::N8,
            // The verified precondition rules out every other length.
            _ => Self::N0,
        }
    }

    fn len(&self) -> (out: usize)
        ensures out == self.count(), out <= INLINE_VALUE_CAPACITY,
    {
        match self {
            Self::N0 => 0,
            Self::N1 => 1,
            Self::N2 => 2,
            Self::N3 => 3,
            Self::N4 => 4,
            Self::N5 => 5,
            Self::N6 => 6,
            Self::N7 => 7,
            Self::N8 => 8,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct InlineValue {
    bytes: [u8; 8],
    len: InlineLength,
}

impl InlineValue {
    pub(crate) closed spec fn view(&self) -> Seq<u8> {
        self.bytes@.take(self.len.count() as int)
    }

    fn new(input: &[u8]) -> (out: Self)
        requires input@.len() <= INLINE_VALUE_CAPACITY,
        ensures out.view() == input@,
    {
        let mut bytes = [0u8; 8];
        let mut i = 0usize;
        while i < input.len()
            invariant i <= input@.len(), input@.len() <= INLINE_VALUE_CAPACITY,
                forall|j: int| 0 <= j < i ==> #[trigger] bytes@[j] == input@[j],
            decreases input.len() - i,
        {
            bytes[i] = input[i];
            i += 1;
        }
        proof {
            assert(bytes@.take(input@.len() as int) =~= input@);
        }
        let len = InlineLength::new(input.len());
        Self { bytes, len }
    }

    pub(crate) fn as_slice(&self) -> (out: &[u8])
        ensures out@ == self.view(), out@.len() <= INLINE_VALUE_CAPACITY,
    {
        vstd::slice::slice_subrange(self.bytes.as_slice(), 0, self.len.len())
    }

    fn materialize_shared(&self) -> (out: SharedPayload)
        ensures out.view() == self.view(),
    {
        let slice = self.as_slice();
        assert(slice@.len() <= INLINE_VALUE_CAPACITY);
        let bytes = vstd::slice::slice_to_vec(slice);
        SharedPayload::from_vec(bytes, INLINE_VALUE_CAPACITY).unwrap()
    }
}

// Independent point reply owner, never a borrow into the mutable index.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PointValue {
    Inline(InlineValue),
    Heap(SharedPayload),
}

impl PointValue {
    pub(crate) closed spec fn view(&self) -> Seq<u8> {
        match self {
            Self::Inline(value) => value.view(),
            Self::Heap(value) => value.view(),
        }
    }

    pub(crate) fn as_slice(&self) -> (out: &[u8])
        ensures out@ == self.view(),
    {
        match self {
            Self::Inline(value) => value.as_slice(),
            Self::Heap(value) => value.as_slice(),
        }
    }
}

enum StoredValue {
    Inline(InlineValue),
    Heap(SharedPayload),
}

impl StoredValue {
    spec fn view(&self) -> Seq<u8> {
        match self {
            Self::Inline(value) => value.view(),
            Self::Heap(value) => value.view(),
        }
    }

    fn as_slice(&self) -> (out: &[u8])
        ensures out@ == self.view(),
    {
        match self {
            Self::Inline(value) => value.as_slice(),
            Self::Heap(value) => value.as_slice(),
        }
    }

    // Point replies own the bytes; no temporary heap owner for inline data.
    fn share_point(&self) -> (out: PointValue)
        ensures out.view() == self.view(),
            (out is Inline) == (self is Inline),
    {
        match self {
            Self::Inline(value) => PointValue::Inline(*value),
            Self::Heap(value) => PointValue::Heap(value.share()),
        }
    }

    // Full Entry/change images keep the original shared representation.
    fn share(&self) -> (out: SharedPayload)
        ensures out.view() == self.view(),
    {
        match self {
            Self::Inline(value) => value.materialize_shared(),
            Self::Heap(value) => value.share(),
        }
    }
}

// Private ownership choice for Put; neither representation changes bytes.
enum PutInput<'a> {
    Borrowed(&'a SharedPayload),
    Owned(SharedPayload),
    Inline(InlineValue),
}

impl PutInput<'_> {
    spec fn view(&self) -> Seq<u8> {
        match self {
            Self::Borrowed(value) => value.view(),
            Self::Owned(value) => value.view(),
            Self::Inline(value) => value.view(),
        }
    }

    fn as_slice(&self) -> (out: &[u8])
        ensures out@ == self.view(),
    {
        match self {
            Self::Borrowed(value) => value.as_slice(),
            Self::Owned(value) => value.as_slice(),
            Self::Inline(value) => value.as_slice(),
        }
    }

    fn into_owned(self) -> (out: StoredValue)
        ensures out.view() == self.view(),
    {
        match self {
            Self::Borrowed(value) => StoredValue::Heap(value.share()),
            Self::Owned(value) => StoredValue::Heap(value),
            Self::Inline(value) => StoredValue::Inline(value),
        }
    }
}

// Offsets, not self-referential slices: a descriptor buffer can be reused
// with a new immutable decided body only after the old descriptors are gone.
pub(crate) enum PointKey {
    Binary { start: usize, end: usize },
    Scalar([u8; 4]),
}

impl PointKey {
    spec fn valid(&self, body: Seq<u8>) -> bool {
        match self {
            Self::Binary { start, end } => *start <= *end && *end <= body.len(),
            Self::Scalar(_) => true,
        }
    }

    spec fn bytes(&self, body: Seq<u8>) -> Seq<u8> {
        match self {
            Self::Binary { start, end } => body.subrange(*start as int, *end as int),
            Self::Scalar(key) => key@,
        }
    }

    fn key_slice<'a>(&'a self, body: &'a [u8]) -> (out: &'a [u8])
        requires self.valid(body@),
        ensures out@ == self.bytes(body@),
    {
        match self {
            Self::Binary { start, end } => vstd::slice::slice_subrange(body, *start, *end),
            Self::Scalar(key) => key.as_slice(),
        }
    }
}

pub(crate) enum PointAction {
    Get,
    Put(SharedPayload),
    PutInline(InlineValue),
    Delete,
}

impl PointAction {
    pub(crate) closed spec fn put_view(&self) -> Option<Seq<u8>> {
        match self {
            Self::Put(value) => Some(value.view()),
            Self::PutInline(value) => Some(value.view()),
            _ => None,
        }
    }

    // The bound remains the caller's negotiated value-byte limit, not
    // the physical inline capacity. A large value uses an independent owner.
    pub(crate) fn put_bytes(bytes: &[u8], limit: usize) -> (out: Option<Self>)
        ensures match out {
            None => bytes@.len() > limit,
            Some(action) => bytes@.len() <= limit
                && action.put_view() == Some(bytes@)
                && (action is PutInline) == (bytes@.len() <= INLINE_VALUE_CAPACITY),
        },
    {
        if bytes.len() > limit { return None; }
        if bytes.len() <= INLINE_VALUE_CAPACITY {
            Some(Self::PutInline(InlineValue::new(bytes)))
        } else {
            Some(Self::Put(SharedPayload::from_vec(
                vstd::slice::slice_to_vec(bytes), limit,
            ).unwrap()))
        }
    }
}

pub(crate) struct OwnedPoint {
    pub(crate) key: PointKey,
    pub(crate) action: PointAction,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub key: Arc<[u8]>,
    /// `None` means keys-only projection. An empty stored value is `Some`.
    pub value: Option<SharedPayload>,
    pub create_revision: i64,
    pub mod_revision: i64,
    pub version: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub revision: i64,
    pub ordinal: usize,
    pub before: Option<Entry>,
    pub after: Option<Entry>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Response {
    Range {
        entries: Vec<Entry>,
        count: usize,
        more: bool,
    },
    Put {
        previous: Option<Entry>,
    },
    DeleteRange {
        deleted: usize,
        previous: Vec<Entry>,
    },
}

#[derive(Debug, Eq, PartialEq)]
pub struct Applied {
    pub revision: i64,
    pub response: Response,
    pub changes: Vec<Change>,
}

struct Stored {
    value: StoredValue,
    create_revision: i64,
    mod_revision: i64,
    version: i64,
}

// Private preparation record; no independent mutable state or allocation.
struct PreparedPut<'a> {
    previous: Option<(&'a Arc<[u8]>, &'a Stored)>,
    stored: Stored,
}

impl Stored {
    spec fn logical(&self) -> crate::v16_application_model::Entry {
        crate::v16_application_model::Entry {
            value: self.value.view(),
            create_revision: self.create_revision as int,
            mod_revision: self.mod_revision as int,
            version: self.version as int,
        }
    }

    fn entry(&self, key: &Arc<[u8]>, keys_only: bool) -> (out: Entry)
        ensures
            out.key_view() == crate::v16_index::key_view(key),
            out.logical() == (crate::v16_application_model::Entry {
                value: if keys_only { Seq::empty() } else { self.value.view() },
                create_revision: self.create_revision as int,
                mod_revision: self.mod_revision as int,
                version: self.version as int,
            }),
            out.value.is_none() == keys_only,
    {
        Entry {
            key: share_key(key),
            value: if keys_only { None } else { Some(self.value.share()) },
            create_revision: self.create_revision,
            mod_revision: self.mod_revision,
            version: self.version,
        }
    }
}

impl Entry {
    spec fn key_view(&self) -> Seq<u8> {
        crate::v16_index::key_view(&self.key)
    }

    spec fn logical(&self) -> crate::v16_application_model::Entry {
        crate::v16_application_model::Entry {
            value: match self.value {
                Some(value) => value.view(),
                None => Seq::empty(),
            },
            create_revision: self.create_revision as int,
            mod_revision: self.mod_revision as int,
            version: self.version as int,
        }
    }

    #[allow(clippy::manual_map)] // Verify the borrowed referent of the Option in each branch.
    fn share(&self) -> (out: Self)
        ensures out.key_view() == self.key_view(), out.logical() == self.logical(),
            out.value.is_none() == self.value.is_none(),
    {
        Self {
            key: share_key(&self.key),
            value: match &self.value {
                Some(value) => Some(value.share()),
                None => None,
            },
            create_revision: self.create_revision,
            mod_revision: self.mod_revision,
            version: self.version,
        }
    }
}

pub struct Application {
    entries: ByteIndex<Stored>,
    revision: i64,
    limits: Limits,
}

enum Scan<'a> {
    Exact(Option<(&'a Arc<[u8]>, &'a Stored)>),
    Interval(ByteRange<'a, Stored>),
}

impl<'a> View for Scan<'a> {
    type V = Seq<(Seq<u8>, Stored)>;

    closed spec fn view(&self) -> Self::V {
        match self {
            Self::Exact(Some((key, stored))) => seq![(crate::v16_index::key_view(*key), **stored)],
            Self::Exact(None) => Seq::empty(),
            Self::Interval(iter) => iter@,
        }
    }
}

impl<'a> Scan<'a> {
    fn next(&mut self) -> (out: Option<(&'a Arc<[u8]>, &'a Stored)>)
        ensures match out {
            Some((key, stored)) => old(self)@.len() > 0
                && (crate::v16_index::key_view(key), *stored) == old(self)@[0]
                && final(self)@ == old(self)@.skip(1),
            None => old(self)@.len() == 0 && final(self)@ == old(self)@,
        },
    {
        match self {
            Self::Exact(item) => item.take(),
            Self::Interval(iter) => iter.next(),
        }
    }
}

} // verus!

#[cfg(not(verus_keep_ghost))]
impl OrderedApplication {
    pub fn next_slot(&self) -> Slot {
        Slot(self.order.next())
    }

    /// Install a decision carrying the immutably bound, validated operations.
    /// Each operation in a new batch occupies its original reply position.
    pub fn install(
        &mut self,
        slot: Slot,
        batch: Option<BatchId>,
        operations: &[Operation<'_>],
    ) -> Result<Installed, InstallError> {
        self.install_slot(slot.0, batch, operations, MAX_BATCH)
    }
}

verus! {

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallError {
    Slot(SlotError),
    BatchTooLarge,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Installed {
    Empty,
    Replay,
    Applied {
        batch: BatchId,
        results: Vec<Result<Applied, Error>>,
    },
}

/// A non-origin installation has no local reply recipient. Its full
/// ordered outcomes are proof witnesses, not retained runtime output.
#[allow(dead_code)] // Canonical runtime integration is not active.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Discarded {
    Empty,
    Replay,
    Applied(BatchId),
}

/// Compact projection for the experimental legacy point adapter. Full
/// application outcomes remain the witness of the verified transition.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct PointResult {
    pub value: Option<PointValue>,
    pub change_count: usize,
    pub entry_count: usize,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PointInstalled {
    Empty,
    Replay,
    Applied {
        batch: BatchId,
        results: Vec<Result<PointResult, Error>>,
    },
}

/// Applies normalized operations at the global ordered application boundary.
pub struct OrderedApplication {
    application: Application,
    order: ApplicationOrder,
}

impl OrderedApplication {
    pub closed spec fn model(&self) -> crate::v16_application_model::Keyspace {
        self.application.model()
    }

    pub closed spec fn policy(&self) -> Limits {
        self.application.policy()
    }

    pub fn new(limits: Limits) -> (out: Self)
        ensures out.model() == crate::v16_application_model::initial(),
            out.policy() == limits,
    {
        Self {
            application: Application::new(limits),
            order: ApplicationOrder::new(),
        }
    }

    pub fn revision(&self) -> i64 {
        self.application.revision()
    }

    pub(crate) fn reply_limits(&self) -> Limits {
        self.application.limits
    }

    /// Install a decision whose provenance and immutable batch identity were
    /// validated by the ordering layer. Empty and replayed slots advance
    /// the cursor without executing operations or generating reply entries.
    /// Each operation in a new batch occupies its original reply position,
    /// including operations rejected by the application.
    fn install_slot(
        &mut self,
        slot: u64,
        batch: Option<BatchId>,
        operations: &[Operation<'_>],
        max_batch: usize,
    ) -> (out: Result<Installed, InstallError>)
        ensures
            final(self).application.policy() == old(self).application.policy(),
            preserves_batch_fields(&old(self).application, &final(self).application, operations@),
            match out {
                Err(error) => final(self).model() == old(self).model()
                    && final(self).order.cursor() == old(self).order.cursor()
                    && final(self).order.seen() == old(self).order.seen()
                    && match error {
                        InstallError::BatchTooLarge => operations@.len() > max_batch,
                        InstallError::Slot(SlotError::OutOfOrder) => operations@.len() <= max_batch
                            && (slot != old(self).order.cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT),
                        InstallError::Slot(SlotError::BatchKind) => operations@.len() <= max_batch
                            && slot == old(self).order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
                            && batch.is_some() == (operations@.len() == 0),
                    },
                Ok(installed) => {
                    &&& slot == old(self).order.cursor()
                    &&& slot < crate::application_slot::GLOBAL_LOG_LIMIT
                    &&& final(self).order.cursor() as int == slot as int + 1
                    &&& operations@.len() <= max_batch
                    &&& batch.is_none() == (operations@.len() == 0)
                    &&& match (installed, batch) {
                        (Installed::Empty, None) => final(self).model() == old(self).model()
                            && final(self).order.seen() == old(self).order.seen(),
                        (Installed::Replay, Some(id)) => final(self).model() == old(self).model()
                            && old(self).order.seen().contains(id.replay_key())
                            && final(self).order.seen() == old(self).order.seen(),
                        (Installed::Applied { batch: applied, results }, Some(id)) => {
                            &&& applied == id
                            &&& !old(self).order.seen().contains(id.replay_key())
                            &&& final(self).order.seen() == old(self).order.seen().insert(id.replay_key())
                            &&& results@.len() == operations@.len()
                            &&& exists|trace: Seq<Application>| #[trigger] batch_steps(operations@, results@, trace)
                                && trace[0] == old(self).application && trace.last() == final(self).application
                        },
                        _ => false,
                    }
                },
            },
    {
        if operations.len() > max_batch {
            return Err(InstallError::BatchTooLarge);
        }
        match self.order.install(slot, batch, operations.is_empty()) {
            Err(error) => Err(InstallError::Slot(error)),
            Ok(Install::Empty) => Ok(Installed::Empty),
            Ok(Install::Replay) => Ok(Installed::Replay),
            Ok(Install::Execute(batch)) => Ok(Installed::Applied {
                batch,
                results: self.application.execute_batch(operations),
            }),
        }
    }
}

// Empty, owner-local descriptor allocations, independent of reply credit.
// No key/value owner may survive in scratch between logical operations.
struct DeleteScratch {
    changes: Vec<Change>,
    previous: Vec<Entry>,
    deleted: usize,
    prev_kv: bool,
}

impl DeleteScratch {
    spec fn ready(&self, limits: Limits) -> bool {
        self.changes@.len() == 0 && self.previous@.len() == 0
        && self.deleted <= limits.scan_entries && self.deleted <= limits.delete_entries
    }
}

spec fn delete_staging_ready(staging: Option<(Vec<Entry>, usize)>, limits: Limits) -> bool {
    match staging {
        Some((entries, requested)) => entries@.len() == 0
            && requested <= limits.scan_entries
            && requested <= limits.delete_entries
            && requested <= limits.change_bytes / 24,
        None => true,
    }
}

struct DiscardScratch {
    changes: Option<Vec<Change>>,
    range: Option<(Vec<Entry>, usize)>,
    delete: Option<DeleteScratch>,
    delete_staging: Option<(Vec<Entry>, usize)>,
}

impl DiscardScratch {
    spec fn ready(&self, limits: Limits) -> bool {
        &&& match self.changes {
            Some(changes) => changes@.len() == 0,
            None => true,
        }
        &&& match self.range {
            Some((entries, requested)) => entries@.len() == 0
                && requested <= limits.response_bytes / 24,
            None => true,
        }
        &&& match self.delete {
            Some(storage) => storage.ready(limits),
            None => true,
        }
        &&& delete_staging_ready(self.delete_staging, limits)
    }

    fn new(_limits: Limits) -> (out: Self)
        ensures out.ready(_limits),
    {
        Self { changes: None, range: None, delete: None, delete_staging: None }
    }
}

impl OrderedApplication {
    /// Non-origin application still executes every ordered operation,
    /// including deterministic failures. No local reply credit is needed.
    #[allow(dead_code)] // Canonical runtime integration is not active.
    pub(crate) fn install_discard_slot(
        &mut self, slot: u64, batch: Option<BatchId>,
        operations: &[Operation<'_>], max_batch: usize,
    ) -> (out: Result<Discarded, InstallError>)
        ensures discard_installation(old(self), final(self), slot, batch, operations@, max_batch, out),
    {
        let mut scratch = DiscardScratch::new(self.application.limits);
        self.install_discard_slot_with_scratch(slot, batch, operations, max_batch, &mut scratch)
    }

    fn install_discard_slot_with_scratch(
        &mut self, slot: u64, batch: Option<BatchId>,
        operations: &[Operation<'_>], max_batch: usize, scratch: &mut DiscardScratch,
    ) -> (out: Result<Discarded, InstallError>)
        requires old(scratch).ready(old(self).application.limits),
        ensures discard_installation(old(self), final(self), slot, batch, operations@, max_batch, out),
            final(scratch).ready(final(self).application.limits),
    {
        if max_batch < operations.len() { return Err(InstallError::BatchTooLarge); }
        match self.order.install(slot, batch, operations.is_empty()) {
            Err(error) => Err(InstallError::Slot(error)),
            Ok(Install::Empty) => Ok(Discarded::Empty),
            Ok(Install::Replay) => Ok(Discarded::Replay),
            Ok(Install::Execute(id)) => {
                self.application.execute_discarded_batch(operations, scratch);
                Ok(Discarded::Applied(id))
            },
        }
    }
}

// Encapsulate the empty-state induction and immutable negotiated maxima
// in the owner used by the canonical non-origin adapter. No snapshot
// or arbitrary Application constructor is exposed.
pub(crate) struct CanonicalOrder {
    inner: OrderedApplication,
    scratch: DiscardScratch,
    key_max: usize,
    value_max: usize,
    max_batch: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CanonicalInstallError {
    InputBounds,
    Install(InstallError),
}

impl CanonicalOrder {
    pub(crate) closed spec fn valid(&self) -> bool {
        fields_bounded(&self.inner.application, self.key_max, self.value_max)
        && self.scratch.ready(self.inner.application.limits)
    }

    pub(crate) fn new(limits: Limits, key_max: usize, value_max: usize, max_batch: usize)
        -> (out: Self)
        ensures out.valid(),
    {
        let inner = OrderedApplication::new(limits);
        proof {
            initial_fields_bounded(&inner.application, key_max, value_max);
            assert(inner.application.limits == limits);
        }
        Self { inner, scratch: DiscardScratch::new(limits), key_max, value_max, max_batch }
    }

    pub(crate) fn revision(&self) -> i64 {
        self.inner.revision()
    }

    pub(crate) fn next_slot(&self) -> u64 {
        self.inner.order.next()
    }

    // Full origin installation and non-origin discard share this very
    // same application and global cursor, including replay suppression.
    pub(crate) fn install_full(&mut self, slot: u64, batch: BatchId,
        operations: &[Operation<'_>]) -> (out: Result<Installed, CanonicalInstallError>)
        requires old(self).valid(),
        ensures final(self).valid(),
    {
        if !put_batch_fields_fit(operations, self.key_max, self.value_max) {
            return Err(CanonicalInstallError::InputBounds);
        }
        let ghost before = self.inner.application;
        let result = self.inner.install_slot(slot, Some(batch), operations, self.max_batch);
        proof {
            assert(preserves_batch_fields(&before, &self.inner.application, operations@));
            assert(fields_bounded(&before, self.key_max, self.value_max));
            assert(input_fields_bounded(operations@, self.key_max, self.value_max));
            assert(fields_bounded(&self.inner.application, self.key_max, self.value_max));
        }
        match result {
            Ok(value) => Ok(value),
            Err(error) => Err(CanonicalInstallError::Install(error)),
        }
    }

    // The prestate premise is established by new and every mutation of
    // this private owner. Recheck the actual executable Put operands,
    // even though the raw decoder has already validated their lengths.
    pub(crate) fn install_discard(&mut self, slot: u64, batch: Option<BatchId>,
        operations: &[Operation<'_>]) -> (out: Result<Discarded, CanonicalInstallError>)
        requires old(self).valid(),
        ensures final(self).valid(),
    {
        if !put_batch_fields_fit(operations, self.key_max, self.value_max) {
            return Err(CanonicalInstallError::InputBounds);
        }
        let ghost before = self.inner.application;
        let result = self.inner.install_discard_slot_with_scratch(
            slot, batch, operations, self.max_batch, &mut self.scratch);
        proof {
            assert(preserves_batch_fields(&before, &self.inner.application, operations@));
            assert(fields_bounded(&before, self.key_max, self.value_max));
            assert(input_fields_bounded(operations@, self.key_max, self.value_max));
            assert(fields_bounded(&self.inner.application, self.key_max, self.value_max));
        }
        match result {
            Ok(value) => Ok(value),
            Err(error) => Err(CanonicalInstallError::Install(error)),
        }
    }
}

// A fresh slot may be executed incrementally only while the canonical
// owner is moved into this cursor. The normal owner cannot install the
// next slot until finish returns it after every operation has executed.
#[allow(dead_code)]
pub(crate) enum OriginStart<'a, 'b> {
    Rejected(CanonicalOrder, CanonicalInstallError),
    Replay(CanonicalOrder),
    Ready(OriginCursor<'a, 'b>),
    Fault,
}

#[allow(dead_code)]
pub(crate) struct OriginCursor<'a, 'b> {
    owner: CanonicalOrder,
    operations: &'a [Operation<'b>],
    slot: u64,
    batch: BatchId,
    offset: usize,
    before: Ghost<CanonicalOrder>,
    trace: Ghost<Seq<Application>>,
    outcomes: Ghost<Seq<Result<Applied, Error>>>,
}

spec fn same_owner_limits(before: &CanonicalOrder, after: &CanonicalOrder) -> bool {
    &&& before.key_max == after.key_max
    &&& before.value_max == after.value_max
    &&& before.max_batch == after.max_batch
    &&& before.inner.application.policy() == after.inner.application.policy()
}

spec fn unchanged_owner(before: &CanonicalOrder, after: &CanonicalOrder) -> bool {
    &&& after.valid()
    &&& same_owner_limits(before, after)
    &&& after.inner.application == before.inner.application
    &&& after.inner.order.cursor() == before.inner.order.cursor()
    &&& after.inner.order.seen() == before.inner.order.seen()
}

pub(crate) closed spec fn origin_start(
    before: &CanonicalOrder, slot: u64, batch: BatchId,
    operations: Seq<Operation<'_>>, out: OriginStart<'_, '_>,
) -> bool {
    let fits = input_fields_bounded(operations, before.key_max, before.value_max);
    match out {
        OriginStart::Rejected(owner, error) => {
            &&& unchanged_owner(before, &owner)
            &&& match error {
                CanonicalInstallError::InputBounds => !fits,
                CanonicalInstallError::Install(InstallError::BatchTooLarge) =>
                    fits && operations.len() > before.max_batch,
                CanonicalInstallError::Install(InstallError::Slot(SlotError::OutOfOrder)) =>
                    fits && operations.len() <= before.max_batch
                    && (slot != before.inner.order.cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT),
                CanonicalInstallError::Install(InstallError::Slot(SlotError::BatchKind)) =>
                    fits && operations.len() <= before.max_batch && operations.len() == 0
                    && slot == before.inner.order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT,
            }
        },
        OriginStart::Replay(owner) => {
            &&& owner.valid()
            &&& same_owner_limits(before, &owner)
            &&& fits && 0 < operations.len() <= before.max_batch
            &&& slot == before.inner.order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
            &&& owner.inner.order.cursor() as int == slot as int + 1
            &&& before.inner.order.seen().contains(batch.replay_key())
            &&& owner.inner.order.seen() == before.inner.order.seen()
            &&& owner.inner.application == before.inner.application
        },
        OriginStart::Fault => false,
        OriginStart::Ready(cursor) => {
            &&& cursor.valid()
            &&& cursor.before@ == *before
            &&& cursor.slot == slot && cursor.batch == batch
            &&& cursor.operations@ == operations
            &&& cursor.offset == 0
        },
    }
}

impl CanonicalOrder {
    #[allow(dead_code)]
    pub(crate) fn begin_origin<'a, 'b>(mut self, slot: u64, batch: BatchId,
        operations: &'a [Operation<'b>]) -> (out: OriginStart<'a, 'b>)
        requires self.valid(),
        ensures origin_start(&self, slot, batch, operations@, out),
    {
        let ghost before = self;
        if !put_batch_fields_fit(operations, self.key_max, self.value_max) {
            return OriginStart::Rejected(self, CanonicalInstallError::InputBounds);
        }
        if operations.len() > self.max_batch {
            return OriginStart::Rejected(self, CanonicalInstallError::Install(InstallError::BatchTooLarge));
        }
        match self.inner.order.install(slot, Some(batch), operations.is_empty()) {
            Err(error) => OriginStart::Rejected(self, CanonicalInstallError::Install(InstallError::Slot(error))),
            Ok(Install::Replay) => OriginStart::Replay(self),
            Ok(Install::Empty) => OriginStart::Fault,
            Ok(Install::Execute(_actual)) => {
                proof {
                    assert(_actual == batch);
                    assert(operations@.take(0) =~= Seq::<Operation<'_>>::empty());
                    assert(batch_steps(operations@.take(0), Seq::<Result<Applied, Error>>::empty(),
                        seq![before.inner.application]));
                }
                let ghost trace = seq![before.inner.application];
                let ghost outcomes = Seq::<Result<Applied, Error>>::empty();
                OriginStart::Ready(OriginCursor {
                    owner: self, operations, slot, batch, offset: 0,
                    before: Ghost(before),
                    trace: Ghost(trace),
                    outcomes: Ghost(outcomes),
                })
            },
        }
    }
}

impl<'a, 'b> OriginCursor<'a, 'b> {
    pub(crate) closed spec fn valid(&self) -> bool {
        &&& self.before@.valid()
        &&& self.owner.valid()
        &&& same_owner_limits(&self.before@, &self.owner)
        &&& self.slot == self.before@.inner.order.cursor()
        &&& self.slot < crate::application_slot::GLOBAL_LOG_LIMIT
        &&& self.owner.inner.order.cursor() as int == self.slot as int + 1
        &&& !self.before@.inner.order.seen().contains(self.batch.replay_key())
        &&& self.owner.inner.order.seen() == self.before@.inner.order.seen().insert(self.batch.replay_key())
        &&& 0 < self.operations@.len() <= self.owner.max_batch
        &&& input_fields_bounded(self.operations@, self.owner.key_max, self.owner.value_max)
        &&& self.offset <= self.operations@.len()
        &&& batch_steps(self.operations@.take(self.offset as int), self.outcomes@, self.trace@)
        &&& self.trace@[0] == self.before@.inner.application
        &&& self.trace@.last() == self.owner.inner.application
    }

    pub(crate) closed spec fn step_result(before: &Self, after: &Self,
        out: Option<(usize, Result<Applied, Error>)>) -> bool {
        &&& after.valid()
        &&& after.before@ == before.before@
        &&& after.operations@ == before.operations@
        &&& after.batch == before.batch && after.slot == before.slot
        &&& match out {
            None => before.offset == before.operations@.len()
                && after.offset == before.offset
                && after.trace@ == before.trace@ && after.outcomes@ == before.outcomes@,
            Some((offset, result)) => offset == before.offset
                && before.offset < before.operations@.len()
                && after.offset as int == before.offset as int + 1
                && after.outcomes@ == before.outcomes@.push(result)
                && after.trace@ == before.trace@.push(after.owner.inner.application)
                && application_step(&before.owner.inner.application, &after.owner.inner.application,
                    &before.operations@[offset as int], result),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn next_result(&mut self) -> (out: Option<(usize, Result<Applied, Error>)>)
        requires old(self).valid(),
        ensures Self::step_result(old(self), final(self), out),
    {
        if self.offset == self.operations.len() { return None; }
        let offset = self.offset;
        let ghost past = self.trace@;
        let ghost prior = self.outcomes@;
        let ghost pre = self.owner.inner.application;
        let result = self.owner.inner.application.execute(&self.operations[offset]);
        let ghost trace = past.push(self.owner.inner.application);
        let ghost outcomes = prior.push(result);
        proof {
            assert(put_fields_bounded(&self.operations@[offset as int], self.owner.key_max, self.owner.value_max));
            step_fields_bounded(&pre, &self.owner.inner.application, &self.operations@[offset as int],
                result, self.owner.key_max, self.owner.value_max);
            let next_ops = self.operations@.take(offset as int + 1);
            let prior_ops = self.operations@.take(offset as int);
            assert forall|j: int| 0 <= j <= offset implies
                #[trigger] application_step(&trace[j], &trace[j + 1], &next_ops[j], outcomes[j]) by {
                if j < offset {
                    assert(trace[j] == past[j] && trace[j + 1] == past[j + 1]);
                    assert(next_ops[j] == prior_ops[j] && outcomes[j] == prior[j]);
                } else {
                    assert(j == offset && next_ops[j] == self.operations@[j] && outcomes[j] == result);
                    assert(trace[j] == past.last() && trace[j + 1] == self.owner.inner.application);
                }
            };
            assert(batch_steps(next_ops, outcomes, trace));
        }
        self.trace = Ghost(trace);
        self.outcomes = Ghost(outcomes);
        self.offset += 1;
        Some((offset, result))
    }

    pub(crate) closed spec fn finish_result(self, out: Option<CanonicalOrder>) -> bool {
        match out {
            None => self.offset < self.operations@.len(),
            Some(owner) => {
                &&& self.offset == self.operations@.len()
                &&& owner == self.owner
                &&& owner.valid()
                &&& batch_steps(self.operations@, self.outcomes@, self.trace@)
                &&& self.trace@[0] == self.before@.inner.application
                &&& self.trace@.last() == owner.inner.application
                &&& preserves_batch_fields(&self.before@.inner.application, &owner.inner.application, self.operations@)
            },
        }
    }

    // An incomplete cursor cannot give its owner back to normal execution.
    // The runtime must treat None as a fatal post-decision fault.
    #[allow(dead_code)]
    pub(crate) fn finish(self) -> (out: Option<CanonicalOrder>)
        requires self.valid(),
        ensures self.finish_result(out),
    {
        if self.offset != self.operations.len() { return None; }
        proof {
            assert(self.operations@.take(self.offset as int) =~= self.operations@);
            batch_preserves_fields(self.operations@, self.outcomes@, self.trace@);
        }
        Some(self.owner)
    }
}

fn put_batch_fields_fit(operations: &[Operation<'_>], key_max: usize, value_max: usize)
    -> (out: bool)
    ensures out == input_fields_bounded(operations@, key_max, value_max),
{
    let mut i = 0;
    while i < operations.len()
        invariant i <= operations.len(),
            forall|j: int| 0 <= j < i ==>
                #[trigger] put_fields_bounded(&operations@[j], key_max, value_max),
        decreases operations.len() - i,
    {
        let fits = match &operations[i] {
            Operation::Put { key, value, .. } => key.len() <= key_max && value.as_slice().len() <= value_max,
            _ => true,
        };
        assert(fits == put_fields_bounded(&operations@[i as int], key_max, value_max));
        if !fits { return false; }
        i += 1;
    }
    true
}

// Closed for the same reason as point_installation: private application
// and order fields must not appear directly in a crate-visible contract.
pub(crate) closed spec fn discard_installation(
    before: &OrderedApplication,
    after: &OrderedApplication,
    slot: u64,
    batch: Option<BatchId>,
    operations: Seq<Operation<'_>>,
    max_batch: usize,
    outcome: Result<Discarded, InstallError>,
) -> bool {
    &&& after.application.policy() == before.application.policy()
    &&& preserves_batch_fields(&before.application, &after.application, operations)
    &&& match outcome {
        Err(error) => after.model() == before.model()
            && after.order.cursor() == before.order.cursor()
            && after.order.seen() == before.order.seen()
            && match error {
                InstallError::BatchTooLarge => operations.len() > max_batch,
                InstallError::Slot(SlotError::OutOfOrder) => operations.len() <= max_batch
                    && (slot != before.order.cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT),
                InstallError::Slot(SlotError::BatchKind) => operations.len() <= max_batch
                    && slot == before.order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
                    && batch.is_some() == (operations.len() == 0),
            },
        Ok(installed) => {
            &&& slot == before.order.cursor()
            &&& slot < crate::application_slot::GLOBAL_LOG_LIMIT
            &&& after.order.cursor() as int == slot as int + 1
            &&& operations.len() <= max_batch
            &&& batch.is_none() == (operations.len() == 0)
            &&& match (installed, batch) {
                (Discarded::Empty, None) => after.model() == before.model()
                    && after.order.seen() == before.order.seen(),
                (Discarded::Replay, Some(id)) => after.model() == before.model()
                    && before.order.seen().contains(id.replay_key())
                    && after.order.seen() == before.order.seen(),
                (Discarded::Applied(applied), Some(id)) => {
                    &&& applied == id
                    &&& !before.order.seen().contains(id.replay_key())
                    &&& after.order.seen() == before.order.seen().insert(id.replay_key())
                    &&& exists|trace: Seq<Application>, full: Seq<Result<Applied, Error>>|
                        #[trigger] batch_steps(operations, full, trace)
                        && trace[0] == before.application && trace.last() == after.application
                },
                _ => false,
            }
        },
    }
}

// The compact installer uses the same cursor, replay key, and full
// application-step relation as install_slot. Only the retained output differs.
pub(crate) closed spec fn point_installation(
    before: &OrderedApplication,
    after: &OrderedApplication,
    slot: u64,
    batch: Option<BatchId>,
    operations: Seq<Operation<'_>>,
    max_batch: usize,
    keep_value: bool,
    outcome: Result<PointInstalled, InstallError>,
) -> bool {
    &&& after.application.policy() == before.application.policy()
    &&& match outcome {
        Err(error) => after.model() == before.model()
            && after.order.cursor() == before.order.cursor()
            && after.order.seen() == before.order.seen()
            && match error {
                InstallError::BatchTooLarge => operations.len() > max_batch,
                InstallError::Slot(SlotError::OutOfOrder) => operations.len() <= max_batch
                    && (slot != before.order.cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT),
                InstallError::Slot(SlotError::BatchKind) => operations.len() <= max_batch
                    && slot == before.order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
                    && batch.is_some() == (operations.len() == 0),
            },
        Ok(installed) => {
            &&& slot == before.order.cursor()
            &&& slot < crate::application_slot::GLOBAL_LOG_LIMIT
            &&& after.order.cursor() as int == slot as int + 1
            &&& operations.len() <= max_batch
            &&& batch.is_none() == (operations.len() == 0)
            &&& match (installed, batch) {
                (PointInstalled::Empty, None) => after.model() == before.model()
                    && after.order.seen() == before.order.seen(),
                (PointInstalled::Replay, Some(id)) => after.model() == before.model()
                    && before.order.seen().contains(id.replay_key())
                    && after.order.seen() == before.order.seen(),
                (PointInstalled::Applied { batch: applied, results }, Some(id)) => {
                    &&& applied == id
                    &&& !before.order.seen().contains(id.replay_key())
                    &&& after.order.seen() == before.order.seen().insert(id.replay_key())
                    &&& results@.len() == operations.len()
                    &&& exists|trace: Seq<Application>, full: Seq<Result<Applied, Error>>|
                        #[trigger] batch_steps(operations, full, trace)
                        && trace[0] == before.application && trace.last() == after.application
                        && point_projections(full, results@, keep_value)
                },
                _ => false,
            }
        },
    }
}

impl OrderedApplication {
    #[allow(dead_code)] // Retain the independently verified full-witness reference installer.
    pub(crate) fn install_point_slot(
        &mut self,
        slot: u64,
        batch: Option<BatchId>,
        operations: &[Operation<'_>],
        max_batch: usize,
        keep_value: bool,
    ) -> (out: Result<PointInstalled, InstallError>)
        ensures point_installation(old(self), final(self), slot, batch, operations@,
            max_batch, keep_value, out),
    {
        if max_batch < operations.len() {
            return Err(InstallError::BatchTooLarge);
        }
        match self.order.install(slot, batch, operations.is_empty()) {
            Err(error) => Err(InstallError::Slot(error)),
            Ok(Install::Empty) => Ok(PointInstalled::Empty),
            Ok(Install::Replay) => Ok(PointInstalled::Replay),
            Ok(Install::Execute(batch)) => Ok(PointInstalled::Applied {
                batch,
                results: self.application.execute_point_batch(operations, keep_value),
            }),
        }
    }
}

pub(crate) closed spec fn fast_point_installation(
    before: &OrderedApplication,
    after: &OrderedApplication,
    slot: u64,
    batch: Option<BatchId>,
    operations: Seq<Operation<'_>>,
    max_batch: usize,
    keep_value: bool,
    outcome: Result<PointInstalled, InstallError>,
) -> bool {
    &&& after.application.policy() == before.application.policy()
    &&& match outcome {
        Err(error) => after.model() == before.model()
            && after.order.cursor() == before.order.cursor()
            && after.order.seen() == before.order.seen()
            && match error {
                InstallError::BatchTooLarge => operations.len() > max_batch,
                InstallError::Slot(SlotError::OutOfOrder) => operations.len() <= max_batch
                    && (slot != before.order.cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT),
                InstallError::Slot(SlotError::BatchKind) => operations.len() <= max_batch
                    && slot == before.order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
                    && batch.is_some() == (operations.len() == 0),
            },
        Ok(installed) => {
            &&& slot == before.order.cursor()
            &&& slot < crate::application_slot::GLOBAL_LOG_LIMIT
            &&& after.order.cursor() as int == slot as int + 1
            &&& operations.len() <= max_batch
            &&& batch.is_none() == (operations.len() == 0)
            &&& match (installed, batch) {
                (PointInstalled::Empty, None) => after.model() == before.model()
                    && after.order.seen() == before.order.seen(),
                (PointInstalled::Replay, Some(id)) => after.model() == before.model()
                    && before.order.seen().contains(id.replay_key())
                    && after.order.seen() == before.order.seen(),
                (PointInstalled::Applied { batch: applied, results }, Some(id)) => {
                    &&& applied == id
                    &&& !before.order.seen().contains(id.replay_key())
                    &&& after.order.seen() == before.order.seen().insert(id.replay_key())
                    &&& results@.len() == operations.len()
                    &&& exists|trace: Seq<Application>|
                        #[trigger] fast_point_steps(operations, results@, trace, keep_value)
                        && trace[0] == before.application && trace.last() == after.application
                },
                _ => false,
            }
        },
    }
}

impl OrderedApplication {
    #[allow(dead_code)] // Retain the verified borrowed-input reference path.
    pub(crate) fn install_fast_point_slot(
        &mut self,
        slot: u64,
        batch: Option<BatchId>,
        operations: &[Operation<'_>],
        max_batch: usize,
        keep_value: bool,
    ) -> (out: Result<PointInstalled, InstallError>)
        ensures fast_point_installation(old(self), final(self), slot, batch, operations@,
            max_batch, keep_value, out),
    {
        if max_batch < operations.len() {
            return Err(InstallError::BatchTooLarge);
        }
        match self.order.install(slot, batch, operations.is_empty()) {
            Err(error) => Err(InstallError::Slot(error)),
            Ok(Install::Empty) => { Ok(PointInstalled::Empty) },
            Ok(Install::Replay) => Ok(PointInstalled::Replay),
            Ok(Install::Execute(batch)) => Ok(PointInstalled::Applied {
                batch,
                results: self.application.execute_fast_point_batch(operations, keep_value),
            }),
        }
    }
}

pub(crate) closed spec fn owned_point_installation(
    before: &OrderedApplication,
    after: &OrderedApplication,
    slot: u64,
    batch: Option<BatchId>,
    operations: Seq<Option<OwnedPoint>>,
    body: Seq<u8>,
    max_batch: usize,
    keep_value: bool,
    outcome: Result<PointInstalled, InstallError>,
) -> bool {
    &&& after.application.policy() == before.application.policy()
    &&& match outcome {
        Err(error) => after.model() == before.model()
            && after.order.cursor() == before.order.cursor()
            && after.order.seen() == before.order.seen()
            && match error {
                InstallError::BatchTooLarge => operations.len() > max_batch,
                InstallError::Slot(SlotError::OutOfOrder) => operations.len() <= max_batch
                    && (slot != before.order.cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT),
                InstallError::Slot(SlotError::BatchKind) => operations.len() <= max_batch
                    && slot == before.order.cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
                    && batch.is_some() == (operations.len() == 0),
            },
        Ok(installed) => {
            &&& slot == before.order.cursor()
            &&& slot < crate::application_slot::GLOBAL_LOG_LIMIT
            &&& after.order.cursor() as int == slot as int + 1
            &&& operations.len() <= max_batch
            &&& batch.is_none() == (operations.len() == 0)
            &&& match (installed, batch) {
                (PointInstalled::Empty, None) => after.model() == before.model()
                    && after.order.seen() == before.order.seen(),
                (PointInstalled::Replay, Some(id)) => after.model() == before.model()
                    && before.order.seen().contains(id.replay_key())
                    && after.order.seen() == before.order.seen(),
                (PointInstalled::Applied { batch: applied, results }, Some(id)) => {
                    &&& applied == id
                    &&& !before.order.seen().contains(id.replay_key())
                    &&& after.order.seen() == before.order.seen().insert(id.replay_key())
                    &&& results@.len() == operations.len()
                    &&& exists|trace: Seq<Application>|
                        #[trigger] owned_point_steps(operations, body, results@, trace, keep_value)
                        && trace[0] == before.application && trace.last() == after.application
                },
                _ => false,
            }
        },
    }
}

impl OrderedApplication {
    pub(crate) fn install_owned_point_slot(
        &mut self,
        slot: u64,
        batch: Option<BatchId>,
        operations: &mut [Option<OwnedPoint>],
        body: &[u8],
        max_batch: usize,
        keep_value: bool,
    ) -> (out: Result<PointInstalled, InstallError>)
        requires valid_owned_points(old(operations)@, body@),
        ensures owned_point_installation(old(self), final(self), slot, batch, old(operations)@,
            body@, max_batch, keep_value, out),
            final(operations)@.len() == old(operations)@.len(),
            match out {
                Ok(PointInstalled::Applied { .. }) => forall|i: int| 0 <= i < final(operations)@.len() ==>
                    #[trigger] final(operations)@[i] is None,
                _ => final(operations)@ == old(operations)@,
            },
    {
        if max_batch < operations.len() {
            return Err(InstallError::BatchTooLarge);
        }
        let ghost before = *self;
        let ghost original = operations@;
        let empty = operations.is_empty();
        assert(empty == (original.len() == 0));
        match self.order.install(slot, batch, empty) {
            Err(error) => {
                let outcome: Result<PointInstalled, InstallError> = Err(InstallError::Slot(error));
                proof {
                    assert(owned_point_installation(&before, self, slot, batch,
                        original, body@, max_batch, keep_value, outcome));
                }
                outcome
            },
            Ok(Install::Empty) => {
                let outcome: Result<PointInstalled, InstallError> = Ok(PointInstalled::Empty);
                proof {
                    assert(owned_point_installation(&before, self, slot, batch,
                        original, body@, max_batch, keep_value, outcome));
                }
                outcome
            },
            Ok(Install::Replay) => {
                let outcome: Result<PointInstalled, InstallError> = Ok(PointInstalled::Replay);
                proof {
                    assert(owned_point_installation(&before, self, slot, batch,
                        original, body@, max_batch, keep_value, outcome));
                }
                outcome
            },
            Ok(Install::Execute(id)) => {
                let ghost initial_app = self.application;
                proof {
                    assert(initial_app == before.application);
                    assert(operations@ == original);
                    assert(batch == Some(id));
                    assert(!before.order.seen().contains(id.replay_key()));
                    assert(self.order.seen() == before.order.seen().insert(id.replay_key()));
                    assert(slot == before.order.cursor());
                    assert(self.order.cursor() as int == slot as int + 1);
                    assert(original.len() <= max_batch);
                    assert(original.len() > 0);
                }
                let results = self.application.execute_owned_point_batch(operations, body, keep_value);
                proof {
                    let trace = choose|trace: Seq<Application>|
                        #[trigger] owned_point_steps(original, body@, results@, trace, keep_value)
                        && trace[0] == initial_app && trace.last() == self.application;
                    assert(trace[0] == before.application);
                    assert(trace.last() == self.application);
                    assert(owned_point_steps(original, body@, results@, trace, keep_value));
                    assert(exists|history: Seq<Application>|
                        #[trigger] owned_point_steps(original, body@, results@, history, keep_value)
                        && history[0] == before.application && history.last() == self.application);
                    assert(results@.len() == original.len());
                    assert(self.application.policy() == before.application.policy());
                }
                let outcome: Result<PointInstalled, InstallError> = Ok(PointInstalled::Applied {
                    batch: id,
                    results,
                });
                proof {
                    assert(owned_point_installation(&before, self, slot, batch,
                        original, body@, max_batch, keep_value, outcome));
                }
                outcome
            },
        }
    }
}

// A normalized point is related to the original borrowed operation by
// exact bytes, not by the physical identity of a slice or allocation.
spec fn point_matches(point: OwnedPoint, body: Seq<u8>, operation: Operation<'_>) -> bool {
    let key = point.key.bytes(body);
    match (point.action, operation) {
        (PointAction::Get, Operation::Range {
            span: Span::Exact(k), limit: 1, keys_only: false, count_only: false,
        }) => k@ == key,
        (PointAction::Put(value), Operation::Put { key: k, value: v, prev_kv: true }) =>
            k@ == key && v.view() == value.view(),
        (PointAction::PutInline(value), Operation::Put { key: k, value: v, prev_kv: true }) =>
            k@ == key && v.view() == value.view(),
        (PointAction::Delete, Operation::DeleteRange { span: Span::Exact(k), prev_kv: true }) =>
            k@ == key,
        _ => false,
    }
}

pub(crate) closed spec fn valid_owned_points(points: Seq<Option<OwnedPoint>>, body: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < points.len() ==> match #[trigger] points[i] {
        Some(point) => point.key.valid(body),
        None => false,
    }
}

spec fn owned_point_step(before: &Application, after: &Application, point: OwnedPoint,
    body: Seq<u8>, result: Result<PointResult, Error>, keep_value: bool) -> bool
{
    match point.action {
        // No fictitious heap owner is needed as an existential witness for
        // inline bytes. State and result are pinned independently, and
        // agree with every matching full application outcome.
        PointAction::PutInline(value) => {
            let key = point.key.bytes(body);
            &&& before.policy() == after.policy()
            &&& after.model() == put_point_model(before, key, value.view(), true)
            &&& compact_view(result) == put_point_view(before, key, value.view(), true, keep_value)
            &&& forall|op: Operation<'_>, full: Result<Applied, Error>|
                #[trigger] point_matches(point, body, op)
                && #[trigger] application_step(before, after, &op, full) ==>
                    full_point_view(full, keep_value) == compact_view(result)
        },
        _ => exists|op: Operation<'_>| #[trigger] point_matches(point, body, op)
            && fast_point_step(before, after, &op, result, keep_value),
    }
}

spec fn owned_point_steps(points: Seq<Option<OwnedPoint>>, body: Seq<u8>,
    results: Seq<Result<PointResult, Error>>, trace: Seq<Application>, keep_value: bool) -> bool
{
    &&& results.len() == points.len()
    &&& trace.len() == points.len() + 1
    &&& forall|i: int| 0 <= i < points.len() ==>
        points[i] is Some && #[trigger] owned_point_step(
            &trace[i], &trace[i + 1], points[i].unwrap(), body, results[i], keep_value)
}

impl Application {
    fn execute_owned_point(&mut self, point: OwnedPoint, body: &[u8], keep_value: bool)
        -> (out: Result<PointResult, Error>)
        requires point.key.valid(body@),
        ensures owned_point_step(old(self), final(self), point, body@, out, keep_value),
            final(self).policy() == old(self).policy(),
    {
        let ghost original = point;
        let key = point.key.key_slice(body);
        match point.action {
            PointAction::Get => {
                let op = Operation::Range {
                    span: Span::Exact(key), limit: 1, keys_only: false, count_only: false,
                };
                let result = self.execute_fast_point(&op, keep_value);
                proof {
                    assert(point_matches(original, body@, op));
                    assert(owned_point_step(old(self), self, original, body@, result, keep_value));
                }
                result
            },
            PointAction::Delete => {
                let op = Operation::DeleteRange { span: Span::Exact(key), prev_kv: true };
                let result = self.execute_fast_point(&op, keep_value);
                proof {
                    assert(point_matches(original, body@, op));
                    assert(owned_point_step(old(self), self, original, body@, result, keep_value));
                }
                result
            },
            PointAction::PutInline(value) => {
                let ghost bytes = value.view();
                let result = self.put_point_input(key, PutInput::Inline(value), true, keep_value);
                proof {
                    assert forall|op: Operation<'_>, full: Result<Applied, Error>|
                        #[trigger] point_matches(original, body@, op)
                        && #[trigger] application_step(old(self), self, &op, full) implies
                        full_point_view(full, keep_value) == compact_view(result) by {
                        match op {
                            Operation::Put { key: k, value: v, prev_kv } => {
                                assert(k@ == key@ && v.view() == bytes && prev_kv);
                                put_point_agrees_with_full(old(self), self, k, v, prev_kv, keep_value, full);
                            },
                            _ => { assert(false); },
                        }
                    };
                    assert(owned_point_step(old(self), self, original, body@, result, keep_value));
                }
                result
            },
            PointAction::Put(value) => {
                let ghost op = Operation::Put { key, value: &value, prev_kv: true };
                let result = self.put_point_input(key, PutInput::Owned(value), true, keep_value);
                proof {
                    assert(point_matches(original, body@, op));
                    assert forall|full: Result<Applied, Error>|
                        #[trigger] application_step(old(self), self, &op, full) implies
                        full_point_view(full, keep_value) == compact_view(result) by {
                        match op {
                            Operation::Put { key: k, value: v, prev_kv } => {
                                put_point_agrees_with_full(old(self), self, k, v, prev_kv, keep_value, full);
                            },
                            _ => { assert(false); },
                        }
                    };
                    assert(fast_point_step(old(self), self, &op, result, keep_value));
                    assert(owned_point_step(old(self), self, original, body@, result, keep_value));
                }
                result
            },
        }
    }

    fn execute_owned_point_batch(&mut self, points: &mut [Option<OwnedPoint>],
        body: &[u8], keep_value: bool) -> (out: Vec<Result<PointResult, Error>>)
        requires valid_owned_points(old(points)@, body@),
        ensures final(self).policy() == old(self).policy(),
            out@.len() == old(points)@.len(),
            final(points)@.len() == old(points)@.len(),
            forall|i: int| 0 <= i < final(points)@.len() ==> #[trigger] final(points)@[i] is None,
            exists|trace: Seq<Application>|
                #[trigger] owned_point_steps(old(points)@, body@, out@, trace, keep_value)
                && trace[0] == *old(self) && trace.last() == *final(self),
    {
        let mut results = Vec::with_capacity(points.len());
        let ghost original = points@;
        let ghost initial = *self;
        let ghost mut trace = seq![initial];
        let mut index = 0;
        while index < points.len()
            invariant
                original == old(points)@,
                valid_owned_points(original, body@),
                points@.len() == original.len(),
                index <= points.len(), results@.len() == index,
                forall|j: int| 0 <= j < points@.len() ==>
                    #[trigger] points@[j] == if j < index { None } else { original[j] },
                self.policy() == initial.policy(),
                trace[0] == initial, trace.last() == *self,
                owned_point_steps(original.take(index as int), body@, results@, trace, keep_value),
            decreases points.len() - index,
        {
            let ghost past = trace;
            let ghost prior_results = results@;
            let ghost before_take = points@;
            let point = {
                let cell = &mut points[index];
                cell.take().unwrap()
            };
            proof {
                assert(point == original[index as int].unwrap());
                assert(points@ == before_take.update(index as int, None));
            }
            let result = self.execute_owned_point(point, body, keep_value);
            results.push(result);
            proof {
                trace = past.push(*self);
                let next = original.take(index as int + 1);
                let prior = original.take(index as int);
                assert forall|j: int| 0 <= j <= index implies
                    next[j] is Some && #[trigger] owned_point_step(
                        &trace[j], &trace[j + 1], next[j].unwrap(), body@, results@[j], keep_value) by {
                    if j < index {
                        assert(trace[j] == past[j] && trace[j + 1] == past[j + 1]);
                        assert(next[j] == prior[j] && results@[j] == prior_results[j]);
                    } else {
                        assert(j == index && next[j] == Some(point) && results@[j] == result);
                        assert(trace[j] == past.last() && trace[j + 1] == *self);
                    }
                };
                assert(owned_point_steps(next, body@, results@, trace, keep_value));
            }
            index += 1;
        }
        proof {
            assert(original.take(index as int) =~= original);
            assert(exists|history: Seq<Application>|
                #[trigger] owned_point_steps(original, body@, results@, history, keep_value)
                && history[0] == initial && history.last() == *self);
        }
        results
    }
}

// A logical view has no dependency on allocation identity or Vec
// representability. This is an additional contract; the full installer
// and the original compact installer retain their existing theorems.
spec fn payload_bytes(value: Option<SharedPayload>) -> Option<Seq<u8>> {
    match value {
        Some(value) => Some(value.view()),
        None => None,
    }
}

spec fn point_bytes(value: Option<PointValue>) -> Option<Seq<u8>> {
    match value {
        Some(value) => Some(value.view()),
        None => None,
    }
}

spec fn heap_point_value(value: Option<SharedPayload>) -> Option<PointValue> {
    match value {
        Some(value) => Some(PointValue::Heap(value)),
        None => None,
    }
}

fn own_heap_point(value: Option<SharedPayload>) -> (out: Option<PointValue>)
    ensures out == heap_point_value(value),
{
    if let Some(value) = value {
        return Some(PointValue::Heap(value));
    }
    None
}

spec fn compact_view(result: Result<PointResult, Error>)
    -> Result<(Option<Seq<u8>>, nat, nat), Error>
{
    match result {
        Ok(result) => Ok((point_bytes(result.value),
            result.change_count as nat, result.entry_count as nat)),
        Err(error) => Err(error),
    }
}

spec fn full_point_view(full: Result<Applied, Error>, keep_value: bool)
    -> Result<(Option<Seq<u8>>, nat, nat), Error>
{
    match full {
        Ok(applied) => Ok((if keep_value { payload_bytes(point_value(applied.response)) } else { None },
            applied.changes@.len(), point_entries(applied.response))),
        Err(error) => Err(error),
    }
}

// Only the serving adapter's exact, one-result, full-value read shape
// is specialized. All other shapes still use the original full relation.
spec fn exact_point_view(before: &Application, key: Seq<u8>, keep_value: bool)
    -> Result<(Option<Seq<u8>>, nat, nat), Error>
{
    let state = before.model();
    if key.len() == 0 {
        Err(Error::InvalidSpan)
    } else if !state.entries.contains_key(key) {
        Ok((None, 0nat, 0nat))
    } else if before.limits.scan_entries == 0 {
        Err(Error::ScanLimit)
    } else if key.len() + state.entries[key].value.len() + 24 > before.limits.response_bytes {
        Err(Error::ResponseLimit)
    } else {
        Ok((if keep_value { Some(state.entries[key].value) } else { None }, 0nat, 1nat))
    }
}

// The full Range theorem is relational. Establish agreement at the byte
// level (not Arc identity), including the deterministic errors for this shape.
proof fn exact_point_agrees_with_full(before: &Application, key: &[u8], keep_value: bool,
    full: Result<Applied, Error>)
    requires key@.len() > 0,
        application_step(before, before, &Operation::Range {
            span: Span::Exact(key), limit: 1, keys_only: false, count_only: false,
        }, full),
    ensures full_point_view(full, keep_value) == exact_point_view(before, key@, keep_value),
{
    let span = Span::Exact(key);
    let state = before.model();
    model_matches(state, before.entries@, span.model());
    let matches = crate::v16_application_model::matching(state, span.model());
    let present = before.entries@.contains_key(key@);
    if present {
        assert(matches =~= set![key@]);
        assert(matches.len() == 1);
    } else {
        assert(matches =~= Set::<Seq<u8>>::empty());
        assert(matches.len() == 0);
    }
    match full {
        Ok(applied) => match applied.response {
            Response::Range { entries, count, more: _ } => {
            assert(range_success(before, &span, 1, false, false, applied));
            assert(count == if present { 1usize } else { 0usize });
            assert(entries@.len() == count);
            if present {
                let keys = response_keys(entries@);
                assert(matches.contains(keys[0]));
                assert(keys[0] == key@);
                assert(entries@[0].key_view() == key@);
                assert(projected_entry(entries@[0], (key@, before.entries@[key@]), false));
                assert(entries@[0].logical().value == state.entries[key@].value);
                assert(entries@[0].value.is_some());
                assert(entries@.drop_last() =~= Seq::<Entry>::empty());
                assert(entries@.last() == entries@[0]);
                reveal_with_fuel(entry_bytes, 2);
            }
            },
            _ => { assert(false); },
        },
        Err(error) => {
            assert(before.range_error(&span, 1, false, false, error));
            if error == Error::ResponseLimit {
                let (pairs, i) = choose|pairs: Seq<(Seq<u8>, Stored)>, i: int|
                    scan_is_model(before, &span, pairs) && 0 <= i < pairs.len()
                    && i < before.limits.scan_entries && i < 1
                    && #[trigger] scanned_bytes(pairs.take(i + 1), false) > before.limits.response_bytes;
                assert(i == 0);
                assert(scan_keys(pairs).to_set().contains(pairs[0].0)) by {
                    assert(scan_keys(pairs)[0] == pairs[0].0);
                    scan_keys(pairs).to_set_ensures();
                }
                assert(present);
                assert(pairs[0].0 == key@);
                assert(pairs[0].1 == before.entries@[key@]);
                scanned_bytes_step(pairs, i, false);
                assert(pairs.take(i) =~= Seq::<(Seq<u8>, Stored)>::empty());
                reveal_with_fuel(scanned_bytes, 2);
            }
        },
    }
}

// The exact Put error order and abstract transition already describe all
// logical images. No ghost Vec or additional trust is needed.
spec fn put_point_view(before: &Application, key: Seq<u8>, value: Seq<u8>,
    prev_kv: bool, keep_value: bool) -> Result<(Option<Seq<u8>>, nat, nat), Error>
{
    match put_error(before.model(), before.limits, key, value, prev_kv) {
        Some(error) => Err(error),
        None => {
            let previous = crate::v16_application_model::lookup(before.model(), key);
            Ok((if keep_value && prev_kv {
                match previous { Some(entry) => Some(entry.value), None => None }
            } else { None }, 1nat, if prev_kv && previous.is_some() { 1nat } else { 0nat }))
        },
    }
}

spec fn put_point_model(before: &Application, key: Seq<u8>, value: Seq<u8>, prev_kv: bool)
    -> crate::v16_application_model::Keyspace
{
    if put_error(before.model(), before.limits, key, value, prev_kv).is_some() {
        before.model()
    } else {
        crate::v16_application_model::put(before.model(), key, value).next
    }
}

proof fn put_point_agrees_with_full(before: &Application, after: &Application,
    key: &[u8], value: &SharedPayload, prev_kv: bool, keep_value: bool,
    full: Result<Applied, Error>)
    requires application_step(before, after, &Operation::Put { key, value, prev_kv }, full),
    ensures after.model() == put_point_model(before, key@, value.view(), prev_kv),
        full_point_view(full, keep_value) == put_point_view(before, key@, value.view(), prev_kv, keep_value),
{
    match full {
        Err(error) => {
            assert(put_error(before.model(), before.limits, key@, value.view(), prev_kv) == Some(error));
        },
        Ok(applied) => {
            assert(put_success(before, after, key@, value.view(), prev_kv, applied));
            let expected = crate::v16_application_model::put(before.model(), key@, value.view());
            assert(expected.previous == crate::v16_application_model::lookup(before.model(), key@));
            match applied.response {
                Response::Put { previous } => {
                    assert(put_previous(previous, expected.previous, key@, prev_kv));
                    match previous {
                        Some(entry) => {
                            assert(entry.logical() == expected.previous.unwrap());
                            assert(entry.value.is_some());
                        },
                        None => {},
                    }
                },
                _ => { assert(false); },
            }
        },
    }
}

spec fn fast_point_step(before: &Application, after: &Application, operation: &Operation<'_>,
    result: Result<PointResult, Error>, keep_value: bool) -> bool
{
    &&& before.policy() == after.policy()
    &&& match operation {
        Operation::Range { span: Span::Exact(key), limit: 1, keys_only: false, count_only: false }
            if key@.len() > 0 => before.model() == after.model()
                && compact_view(result) == exact_point_view(before, key@, keep_value)
                && forall|full: Result<Applied, Error>|
                    #[trigger] application_step(before, after, operation, full) ==>
                    full_point_view(full, keep_value) == compact_view(result),
        Operation::Put { key, value, prev_kv } =>
            after.model() == put_point_model(before, key@, value.view(), *prev_kv)
                && compact_view(result) == put_point_view(before, key@, value.view(), *prev_kv, keep_value)
                && forall|full: Result<Applied, Error>|
                    #[trigger] application_step(before, after, operation, full) ==>
                    full_point_view(full, keep_value) == compact_view(result),
        _ => exists|full: Result<Applied, Error>|
            #[trigger] application_step(before, after, operation, full)
                && point_projection(full, result, keep_value),
    }
}

spec fn fast_point_steps(operations: Seq<Operation<'_>>, results: Seq<Result<PointResult, Error>>,
    trace: Seq<Application>, keep_value: bool) -> bool
{
    &&& results.len() == operations.len()
    &&& trace.len() == operations.len() + 1
    &&& forall|i: int| 0 <= i < operations.len() ==>
        #[trigger] fast_point_step(&trace[i], &trace[i + 1], &operations[i], results[i], keep_value)
}

impl Application {
    fn exact_point_read(&self, key: &[u8], keep_value: bool)
        -> (out: Result<PointResult, Error>)
        ensures compact_view(out) == exact_point_view(self, key@, keep_value),
    {
        if key.is_empty() { return Err(Error::InvalidSpan); }
        let Some((_, stored)) = self.entries.get(key) else {
            return Ok(PointResult { value: None, change_count: 0, entry_count: 0 });
        };
        if self.limits.scan_entries == 0 { return Err(Error::ScanLimit); }
        charge_entry(0, key.len(), stored.value.as_slice().len(), self.limits.response_bytes)
            .ok_or(Error::ResponseLimit)?;
        let value = if keep_value { Some(stored.value.share_point()) } else { None };
        Ok(PointResult { value, change_count: 0, entry_count: 1 })
    }

    fn execute_fast_point(&mut self, operation: &Operation<'_>, keep_value: bool)
        -> (out: Result<PointResult, Error>)
        ensures fast_point_step(old(self), final(self), operation, out, keep_value),
    {
        match operation {
            Operation::Range { span: Span::Exact(key), limit: 1, keys_only: false, count_only: false }
                if !key.is_empty() => {
                let result = self.exact_point_read(key, keep_value);
                proof {
                    assert forall|full: Result<Applied, Error>|
                        #[trigger] application_step(old(self), self, operation, full) implies
                        full_point_view(full, keep_value) == compact_view(result) by {
                        assert(*operation == (Operation::Range {
                            span: Span::Exact(*key), limit: 1, keys_only: false, count_only: false,
                        }));
                        assert(application_step(self, self, operation, full));
                        exact_point_agrees_with_full(self, key, keep_value, full);
                    };
                }
                result
            },
            Operation::Put { key, value, prev_kv } => {
                let result = self.put_point(key, value, *prev_kv, keep_value);
                proof {
                    assert forall|full: Result<Applied, Error>|
                        #[trigger] application_step(old(self), self, operation, full) implies
                        full_point_view(full, keep_value) == compact_view(result) by {
                        assert(*operation == (Operation::Put { key: *key, value: *value, prev_kv: *prev_kv }));
                        put_point_agrees_with_full(old(self), self, key, value, *prev_kv, keep_value, full);
                    };
                }
                result
            },
            _ => {
                let full = self.execute(operation);
                let (result, _) = compact_point(full, keep_value);
                proof {
                    assert(exists|witness: Result<Applied, Error>|
                        #[trigger] application_step(old(self), self, operation, witness)
                        && point_projection(witness, result, keep_value));
                }
                result
            },
        }
    }

    fn execute_fast_point_batch(&mut self, operations: &[Operation<'_>], keep_value: bool)
        -> (out: Vec<Result<PointResult, Error>>)
        ensures out@.len() == operations@.len(),
            final(self).policy() == old(self).policy(),
            exists|trace: Seq<Application>|
                #[trigger] fast_point_steps(operations@, out@, trace, keep_value)
                && trace[0] == *old(self) && trace.last() == *final(self),
    {
        let mut results = Vec::with_capacity(operations.len());
        let mut index = 0;
        let ghost initial = *self;
        let ghost mut trace = seq![initial];
        while index < operations.len()
            invariant index <= operations.len(), results@.len() == index,
                self.policy() == initial.policy(),
                trace[0] == initial, trace.last() == *self,
                fast_point_steps(operations@.take(index as int), results@, trace, keep_value),
            decreases operations.len() - index,
        {
            let ghost past = trace;
            let ghost prior_results = results@;
            let compact = self.execute_fast_point(&operations[index], keep_value);
            results.push(compact);
            proof {
                trace = past.push(*self);
                let next_ops = operations@.take(index as int + 1);
                let prior_ops = operations@.take(index as int);
                assert forall|j: int| 0 <= j <= index implies
                    #[trigger] fast_point_step(&trace[j], &trace[j + 1], &next_ops[j], results@[j], keep_value) by {
                    if j < index {
                        assert(trace[j] == past[j] && trace[j + 1] == past[j + 1]);
                        assert(next_ops[j] == prior_ops[j] && results@[j] == prior_results[j]);
                    } else {
                        assert(j == index && next_ops[j] == operations@[j] && results@[j] == compact);
                        assert(trace[j] == past.last() && trace[j + 1] == *self);
                    }
                };
                assert(fast_point_steps(next_ops, results@, trace, keep_value));
            }
            index += 1;
        }
        proof {
            assert(operations@.take(index as int) =~= operations@);
            assert(exists|history: Seq<Application>|
                #[trigger] fast_point_steps(operations@, results@, history, keep_value)
                && history[0] == initial && history.last() == *self);
        }
        results
    }
}

spec fn point_entries(response: Response) -> nat {
    match response {
        Response::Range { entries, .. } => entries@.len(),
        Response::Put { previous } => if previous.is_some() { 1nat } else { 0nat },
        Response::DeleteRange { previous, .. } => previous@.len(),
    }
}

spec fn point_value(response: Response) -> Option<SharedPayload> {
    match response {
        Response::Range { entries, .. } =>
            if entries@.len() == 0 { None } else { entries@[0].value },
        Response::Put { previous } => match previous {
            Some(entry) => entry.value,
            None => None,
        },
        Response::DeleteRange { previous, .. } =>
            if previous@.len() == 0 { None } else { previous@[0].value },
    }
}

spec fn point_projection(full: Result<Applied, Error>, compact: Result<PointResult, Error>,
    keep_value: bool) -> bool {
    match (full, compact) {
        (Err(error), Err(projected)) => error == projected,
        (Ok(applied), Ok(projected)) => {
            &&& projected.change_count as nat == applied.changes@.len()
            &&& projected.entry_count as nat == point_entries(applied.response)
            &&& projected.value == if keep_value { heap_point_value(point_value(applied.response)) } else { None }
        },
        _ => false,
    }
}

spec fn point_projections(full: Seq<Result<Applied, Error>>,
    compact: Seq<Result<PointResult, Error>>, keep_value: bool) -> bool {
    &&& full.len() == compact.len()
    &&& forall|i: int| 0 <= i < full.len() ==>
        #[trigger] point_projection(full[i], compact[i], keep_value)
}

fn take_point_value(entries: Vec<Entry>, keep_value: bool) -> (out: Option<SharedPayload>)
    ensures out == if keep_value && entries@.len() > 0 { entries@[0].value } else { None },
{
    if keep_value && !entries.is_empty() {
        let mut cursor = entries.into_iter();
        cursor.next().unwrap().value
    } else {
        None
    }
}

// Consume rather than clone the selected payload. Change images are still
// produced by the original verified operation, then dropped immediately.
// Return the now-empty allocation so a following Put can reuse it.
fn compact_point(full: Result<Applied, Error>, keep_value: bool)
    -> (out: (Result<PointResult, Error>, Vec<Change>))
    ensures point_projection(full, out.0, keep_value), out.1@.len() == 0,
{
    match full {
        Err(error) => (Err(error), Vec::new()),
        Ok(applied) => {
            let change_count = applied.changes.len();
            let (entry_count, value) = match applied.response {
                Response::Range { entries, .. } => {
                    let count = entries.len();
                    (count, take_point_value(entries, keep_value))
                },
                Response::Put { previous } => {
                    let count = if previous.is_some() { 1usize } else { 0usize };
                    let value = if keep_value {
                        match previous {
                            Some(entry) => entry.value,
                            None => None,
                        }
                    } else { None };
                    (count, value)
                },
                Response::DeleteRange { previous, .. } => {
                    let count = previous.len();
                    (count, take_point_value(previous, keep_value))
                },
            };
            let mut changes = applied.changes;
            while !changes.is_empty()
                decreases changes.len(),
            {
                let _ = changes.pop();
            }
            let value = own_heap_point(value);
            (Ok(PointResult { value, change_count, entry_count }), changes)
        },
    }
}

impl Application {
    fn execute_point_batch(&mut self, operations: &[Operation<'_>], keep_value: bool)
        -> (out: Vec<Result<PointResult, Error>>)
        ensures
            out@.len() == operations@.len(),
            final(self).policy() == old(self).policy(),
            exists|trace: Seq<Application>, full: Seq<Result<Applied, Error>>|
                #[trigger] batch_steps(operations@, full, trace)
                && trace[0] == *old(self) && trace.last() == *final(self)
                && point_projections(full, out@, keep_value),
    {
        let mut results = Vec::with_capacity(operations.len());
        let mut scratch: Vec<Change> = Vec::new();
        let mut i = 0;
        let ghost initial = *self;
        let ghost mut trace = seq![initial];
        let ghost mut full = Seq::<Result<Applied, Error>>::empty();
        while i < operations.len()
            invariant
                i <= operations.len(), results@.len() == i,
                scratch@.len() == 0,
                self.policy() == initial.policy(),
                trace[0] == initial, trace.last() == *self,
                batch_steps(operations@.take(i as int), full, trace),
                point_projections(full, results@, keep_value),
            decreases operations.len() - i,
        {
            let ghost past = trace;
            let ghost prior_full = full;
            let ghost prior_results = results@;
            let (outcome, unused) = match &operations[i] {
                Operation::Put { key, value, prev_kv } =>
                    (self.put_reusing_changes(key, value, *prev_kv, scratch, true), Vec::new()),
                _ => (self.execute(&operations[i]), scratch),
            };
            proof {
                assert(application_step(&past.last(), self, &operations@[i as int], outcome));
            }
            let (projected, returned) = compact_point(outcome, keep_value);
            scratch = if matches!(operations[i], Operation::Put { .. }) {
                returned
            } else { unused };
            results.push(projected);
            proof {
                trace = past.push(*self);
                full = prior_full.push(outcome);
                let next_ops = operations@.take(i as int + 1);
                let prior_ops = operations@.take(i as int);
                assert forall|j: int| 0 <= j <= i implies
                    #[trigger] application_step(&trace[j], &trace[j + 1], &next_ops[j], full[j]) by {
                    if j < i {
                        assert(trace[j] == past[j] && trace[j + 1] == past[j + 1]);
                        assert(next_ops[j] == prior_ops[j] && full[j] == prior_full[j]);
                    } else {
                        assert(j == i && next_ops[j] == operations@[j] && full[j] == outcome);
                        assert(trace[j] == past.last() && trace[j + 1] == *self);
                    }
                };
                assert forall|j: int| 0 <= j <= i implies
                    #[trigger] point_projection(full[j], results@[j], keep_value) by {
                    if j < i {
                        assert(full[j] == prior_full[j] && results@[j] == prior_results[j]);
                    } else {
                        assert(full[j] == outcome && results@[j] == projected);
                    }
                };
                assert(batch_steps(next_ops, full, trace));
                assert(point_projections(full, results@, keep_value));
            }
            i += 1;
        }
        proof {
            assert(operations@.take(i as int) =~= operations@);
            assert(exists|history: Seq<Application>, outcomes: Seq<Result<Applied, Error>>|
                #[trigger] batch_steps(operations@, outcomes, history)
                && history[0] == initial && history.last() == *self
                && point_projections(outcomes, results@, keep_value));
        }
        results
    }
}

impl Application {
    pub fn new(limits: Limits) -> (out: Self)
        ensures out.model() == crate::v16_application_model::initial(), out.policy() == limits,
    {
        let out = Self {
            entries: ByteIndex::new(),
            revision: 1,
            limits,
        };
        proof { assert(out.model().entries =~= Map::<Seq<u8>, crate::v16_application_model::Entry>::empty()); }
        out
    }

    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// Execute one already ordered, normalized operation. Errors leave the
    /// map and revision intact and produce no changes.
    pub fn apply(&mut self, operation: Operation<'_>) -> (out: Result<Applied, Error>)
        ensures application_step(old(self), final(self), &operation, out),
    {
        self.execute(&operation)
    }

    fn execute(&mut self, operation: &Operation<'_>) -> (out: Result<Applied, Error>)
        ensures application_step(old(self), final(self), operation, out),
    {
        match operation {
            Operation::Range {
                span,
                limit,
                keys_only,
                count_only,
            } => self.range(span, *limit, *keys_only, *count_only),
            Operation::Put {
                key,
                value,
                prev_kv,
            } => self.put(key, value, *prev_kv),
            Operation::DeleteRange { span, prev_kv } => self.delete_range(span, *prev_kv),
        }
    }


    // The ghost sequence witnesses every full outcome, while execution
    // retains only one result at a time. This is not a second apply engine.
    fn execute_discarded_batch(&mut self, operations: &[Operation<'_>], scratch: &mut DiscardScratch)
        requires old(scratch).ready(old(self).limits),
        ensures
            final(scratch).ready(final(self).limits),
            final(self).policy() == old(self).policy(),
            preserves_batch_fields(old(self), final(self), operations@),
            exists|trace: Seq<Application>, full: Seq<Result<Applied, Error>>|
                #[trigger] batch_steps(operations@, full, trace)
                && trace[0] == *old(self) && trace.last() == *final(self),
    {
        let mut offset = 0;
        let ghost initial = *self;
        let ghost mut trace = seq![initial];
        let ghost mut outcomes = Seq::<Result<Applied, Error>>::empty();
        while offset < operations.len()
            invariant
                offset <= operations.len(),
                scratch.ready(self.limits),
                self.policy() == initial.policy(),
                trace[0] == initial, trace.last() == *self,
                batch_steps(operations@.take(offset as int), outcomes, trace),
            decreases operations.len() - offset,
        {
            let ghost past = trace;
            let ghost prior = outcomes;
            let operation = &operations[offset];
            let (discarded, range_requested) = match operation {
                Operation::Put { key, value, prev_kv } => {
                    let mut previous = None;
                    std::mem::swap(&mut scratch.changes, &mut previous);
                    let changes = match previous {
                        Some(changes) => changes,
                        None => Vec::with_capacity(1),
                    };
                    (self.put_reusing_changes(key, value, *prev_kv, changes, true), None)
                },
                Operation::Range { span, limit, keys_only, count_only } => {
                    // Preserve broad scratch across point and count-only reads.
                    if *count_only || matches!(span, Span::Exact(_)) {
                        (self.execute(operation), None)
                    } else {
                        let mut previous = None;
                        std::mem::swap(&mut scratch.range, &mut previous);
                        let mut entries = Vec::new();
                        let mut requested = 0usize;
                        if let Some((reused, size)) = previous {
                            entries = reused;
                            requested = size;
                        }
                        let (result, requested) = self.range_reusing_entries(
                            span, *limit, *keys_only, *count_only, entries, requested);
                        (result, Some(requested))
                    }
                },
                Operation::DeleteRange { span, prev_kv } => {
                    if matches!(span, Span::Exact(_)) {
                        (self.execute(operation), None)
                    } else {
                        let mut previous = None;
                        std::mem::swap(&mut scratch.delete, &mut previous);
                        (self.delete_range_reusing_outputs(span, *prev_kv, previous,
                            &mut scratch.delete_staging, true), None)
                    }
                },
            };
            proof {
                assert(application_step(&past.last(), self, &operations@[offset as int], discarded));
                trace = past.push(*self);
                outcomes = prior.push(discarded);
                let next_ops = operations@.take(offset as int + 1);
                let prior_ops = operations@.take(offset as int);
                assert forall|j: int| 0 <= j <= offset implies
                    #[trigger] application_step(&trace[j], &trace[j + 1], &next_ops[j], outcomes[j]) by {
                    if j < offset {
                        assert(trace[j] == past[j] && trace[j + 1] == past[j + 1]);
                        assert(next_ops[j] == prior_ops[j] && outcomes[j] == prior[j]);
                    } else {
                        assert(j == offset && next_ops[j] == operations@[j] && outcomes[j] == discarded);
                        assert(trace[j] == past.last() && trace[j + 1] == *self);
                    }
                };
                assert(batch_steps(next_ops, outcomes, trace));
            }
            // Recover only empty descriptors. An error may consume scratch;
            // a subsequent operation recreates storage on demand.
            match (operation, discarded) {
                (Operation::Put { .. }, Ok(applied)) => {
                let mut changes = applied.changes;
                changes.clear();
                scratch.changes = Some(changes);
                },
                (Operation::Range { .. }, Ok(applied)) => {
                    if let (Some(requested), Response::Range { mut entries, .. }) =
                        (range_requested, applied.response) {
                        entries.clear();
                        scratch.range = Some((entries, requested));
                    }
                },
                (Operation::DeleteRange { span, prev_kv }, Ok(applied)) => {
                    if let (false, Response::DeleteRange { deleted, mut previous }) =
                        (matches!(span, Span::Exact(_)), applied.response) {
                        let mut changes = applied.changes;
                        changes.clear();
                        previous.clear();
                        scratch.delete = Some(DeleteScratch { changes, previous, deleted, prev_kv: *prev_kv });
                    }
                },
                _ => {},
            }
            offset += 1;
        }
        proof {
            assert(operations@.take(offset as int) =~= operations@);
            batch_preserves_fields(operations@, outcomes, trace);
            assert(exists|history: Seq<Application>, full: Seq<Result<Applied, Error>>|
                #[trigger] batch_steps(operations@, full, history)
                && history[0] == initial && history.last() == *self);
        }
    }

    fn execute_batch(&mut self, operations: &[Operation<'_>]) -> (out: Vec<Result<Applied, Error>>)
        ensures
            out@.len() == operations@.len(),
            final(self).policy() == old(self).policy(),
            preserves_batch_fields(old(self), final(self), operations@),
            exists|trace: Seq<Application>| #[trigger] batch_steps(operations@, out@, trace)
                && trace[0] == *old(self) && trace.last() == *final(self),
    {
        let mut results = Vec::with_capacity(operations.len());
        let mut i = 0;
        let ghost initial = *self;
        let ghost mut trace = seq![initial];
        while i < operations.len()
            invariant
                i <= operations.len(), results@.len() == i,
                self.policy() == initial.policy(),
                trace[0] == initial, trace.last() == *self,
                batch_steps(operations@.take(i as int), results@, trace),
            decreases operations.len() - i,
        {
            let ghost past = trace;
            let ghost prior_results = results@;
            let result = self.execute(&operations[i]);
            results.push(result);
            proof {
                trace = past.push(*self);
                let next_ops = operations@.take(i as int + 1);
                let prior_ops = operations@.take(i as int);
                assert forall|j: int| 0 <= j <= i implies
                    #[trigger] application_step(&trace[j], &trace[j + 1], &next_ops[j], results@[j]) by {
                    if j < i {
                        assert(trace[j] == past[j] && trace[j + 1] == past[j + 1]);
                        assert(next_ops[j] == prior_ops[j] && results@[j] == prior_results[j]);
                    } else {
                        assert(j == i && next_ops[j] == operations@[j] && results@[j] == result);
                        assert(trace[j] == past.last() && trace[j + 1] == *self);
                    }
                };
                assert(batch_steps(next_ops, results@, trace));
            }
            i += 1;
        }
        proof {
            assert(operations@.take(i as int) =~= operations@);
            batch_preserves_fields(operations@, results@, trace);
            assert(exists|history: Seq<Application>| #[trigger] batch_steps(operations@, results@, history)
                && history[0] == initial && history.last() == *self);
        }
        results
    }
}


spec fn batch_steps(
    operations: Seq<Operation<'_>>,
    replies: Seq<Result<Applied, Error>>,
    trace: Seq<Application>,
) -> bool {
    &&& replies.len() == operations.len()
    &&& trace.len() == operations.len() + 1
    &&& forall|i: int| 0 <= i < operations.len() ==>
        #[trigger] application_step(&trace[i], &trace[i + 1], &operations[i], replies[i])
}
pub closed spec fn application_step(
    before: &Application,
    after: &Application,
    operation: &Operation<'_>,
    outcome: Result<Applied, Error>,
) -> bool {
    &&& before.limits == after.limits
    &&& match outcome {
        Err(error) => before.model() == after.model() && match operation {
            Operation::Range { span, limit, keys_only, count_only } =>
                before.range_error(span, *limit, *keys_only, *count_only, error),
            Operation::Put { key, value, prev_kv } =>
                put_error(before.model(), before.limits, key@, value.view(), *prev_kv) == Some(error),
            Operation::DeleteRange { span, prev_kv } => before.delete_error(span, *prev_kv, error),
        },
        Ok(applied) => match operation {
            Operation::Range { span, limit, keys_only, count_only } =>
                before.model() == after.model()
                    && range_success(before, span, *limit, *keys_only, *count_only, applied),
            Operation::Put { key, value, prev_kv } =>
                put_success(before, after, key@, value.view(), *prev_kv, applied),
            Operation::DeleteRange { span, prev_kv } =>
                delete_range_success(before, after, span, *prev_kv, applied),
        },
    }
}

spec fn range_success(before: &Application, span: &Span<'_>, limit: i64, keys_only: bool, count_only: bool, applied: Applied) -> bool {
    &&& crate::v16_application_model::span_valid(span.model())
    &&& limit >= 0
    &&& applied.revision == before.revision
    &&& applied.changes@.len() == 0
    &&& match applied.response {
        Response::Range { entries, count, more } => {
            &&& count as nat == crate::v16_application_model::range_count(before.model(), span.model())
            &&& count <= before.limits.scan_entries
            &&& entry_bytes(entries@) <= before.limits.response_bytes
            &&& if count_only { entries@.len() == 0 && !more } else {
                &&& crate::v16_application_model::range_keys(before.model(), span.model(), limit as int, response_keys(entries@))
                &&& more == (entries@.len() < count)
            }
            &&& forall|i: int| 0 <= i < entries@.len() ==> {
                let entry = #[trigger] entries@[i];
                before.entries@.contains_key(entry.key_view()) &&
                    projected_entry(entry, (entry.key_view(), before.entries@[entry.key_view()]), keys_only)
            }
        },
        _ => false,
    }
}

spec fn delete_range_success(before: &Application, after: &Application, span: &Span<'_>, prev_kv: bool, applied: Applied) -> bool {
    let expected = crate::v16_application_model::delete(before.model(), span.model());
    let keys = applied.changes@.map_values(|c: Change| match c.before {
        Some(entry) => entry.key_view(), None => Seq::empty(),
    });
    &&& expected.status is Ok
    &&& after.model() == expected.next
    &&& applied.revision as int == expected.next.revision
    &&& applied.changes@.len() <= before.limits.scan_entries
    &&& applied.changes@.len() <= before.limits.delete_entries
    &&& entry_bytes(deletion_images(applied.changes@)) <= before.limits.change_bytes
    &&& keys.to_set() == expected.removed.dom()
    &&& keys.no_duplicates()
    &&& forall|i: int, j: int| #![trigger keys[i], keys[j]]
        0 <= i < j < keys.len() ==> crate::v16_application_model::lex_lt(keys[i], keys[j])
    &&& forall|i: int| 0 <= i < applied.changes@.len() ==> {
        let c = #[trigger] applied.changes@[i];
        &&& c.revision == applied.revision && c.ordinal as int == i && c.after.is_none()
        &&& match c.before {
            Some(entry) => expected.removed.contains_key(entry.key_view())
                && entry.logical() == expected.removed[entry.key_view()] && entry.value.is_some(),
            None => false,
        }
    }
    &&& match applied.response {
        Response::DeleteRange { deleted, previous } => {
            &&& deleted == applied.changes@.len()
            &&& previous@.len() == if prev_kv { deleted as nat } else { 0nat }
            &&& entry_bytes(previous@) <= before.limits.response_bytes
            &&& forall|i: int| 0 <= i < previous@.len() ==> {
                let entry = #[trigger] previous@[i];
                entry.key_view() == keys[i] && entry.logical() == expected.removed[keys[i]]
                    && entry.value.is_some()
            }
        },
        _ => false,
    }
}

spec fn put_success(before: &Application, after: &Application, key: Seq<u8>, value: Seq<u8>, prev_kv: bool, applied: Applied) -> bool {
    let expected = crate::v16_application_model::put(before.model(), key, value);
    &&& expected.status is Ok
    &&& put_error(before.model(), before.limits, key, value, prev_kv).is_none()
    &&& after.model() == expected.next
    &&& applied.revision as int == expected.next.revision
    &&& match applied.response {
        Response::Put { previous } => put_previous(previous, expected.previous, key, prev_kv),
        _ => false,
    }
    &&& applied.changes@.len() == 1
    &&& applied.changes@[0].ordinal == 0
    &&& applied.changes@[0].revision == applied.revision
    &&& put_previous(applied.changes@[0].before, expected.previous, key, true)
    &&& match applied.changes@[0].after {
        Some(after) => after.key_view() == key && after.logical() == expected.next.entries[key]
            && after.value.is_some(),
        None => false,
    }
}

spec fn project(entries: Map<Seq<u8>, Stored>) -> Map<Seq<u8>, crate::v16_application_model::Entry> {
    Map::new(entries.dom(), |k: Seq<u8>| entries[k].logical())
}

spec fn scan_keys(pairs: Seq<(Seq<u8>, Stored)>) -> Seq<Seq<u8>> {
    pairs.map_values(|pair: (Seq<u8>, Stored)| pair.0)
}

spec fn response_keys(entries: Seq<Entry>) -> Seq<Seq<u8>> {
    entries.map_values(|entry: Entry| entry.key_view())
}

spec fn projected_entry(entry: Entry, pair: (Seq<u8>, Stored), keys_only: bool) -> bool {
    let stored = pair.1.logical();
    &&& entry.key_view() == pair.0
    &&& entry.value.is_none() == keys_only
    &&& entry.logical().value == if keys_only { Seq::<u8>::empty() } else { stored.value }
    &&& entry.create_revision as int == stored.create_revision
    &&& entry.mod_revision as int == stored.mod_revision
    &&& entry.version as int == stored.version
}

spec fn result_len(count: int, limit: int, count_only: bool) -> int {
    if count_only { 0 } else if limit == 0 || count <= limit { count } else { limit }
}

// V16b.3: exact R16 frame size, not the amount of logical application
// data. Keep presence (including empty values) in the wire-size model.
spec fn wire_entry_size(entry: Entry) -> nat {
    image_bytes(entry) + 5 + if entry.value.is_some() { 4nat } else { 0nat }
}

spec fn wire_entries_size(entries: Seq<Entry>) -> nat
    decreases entries.len(),
{
    if entries.len() == 0 { 0 }
    else { wire_entries_size(entries.drop_last()) + wire_entry_size(entries.last()) }
}

pub(crate) closed spec fn reply_wire_size(result: Result<Applied, Error>) -> nat {
    match result {
        Err(_) => 10,
        Ok(applied) => match applied.response {
            Response::Range { entries, .. } => 30 + wire_entries_size(entries@),
            Response::Put { previous } => 18 + match previous {
                Some(entry) => wire_entry_size(entry), None => 0nat,
            },
            Response::DeleteRange { previous, .. } => 29 + wire_entries_size(previous@),
        },
    }
}

fn wire_entry_len(entry: &Entry) -> (out: Option<usize>)
    ensures match out {
        Some(n) => n as nat == wire_entry_size(*entry),
        None => wire_entry_size(*entry) > usize::MAX,
    },
{
    let key = key_bytes(&entry.key).len();
    let value = match &entry.value {
        Some(value) => value.as_slice().len().checked_add(4)?,
        None => 0,
    };
    key.checked_add(value)?.checked_add(29)
}

fn wire_entries_len(entries: &[Entry]) -> (out: Option<usize>)
    ensures match out {
        Some(n) => n as nat == wire_entries_size(entries@),
        None => wire_entries_size(entries@) > usize::MAX,
    },
{
    let mut size = 0usize;
    let mut i = 0usize;
    while i < entries.len()
        invariant i <= entries.len(), size as nat == wire_entries_size(entries@.take(i as int)),
        decreases entries.len() - i,
    {
        proof {
            assert(entries@.take(i as int + 1).drop_last() =~= entries@.take(i as int));
            assert(entries@.take(i as int + 1).last() == entries@[i as int]);
            reveal_with_fuel(wire_entries_size, 2);
        }
        let Some(n) = wire_entry_len(&entries[i]) else {
            proof { wire_size_monotone(entries@, i as int + 1); }
            return None;
        };
        let Some(next) = size.checked_add(n) else {
            proof { wire_size_monotone(entries@, i as int + 1); }
            return None;
        };
        size = next;
        i += 1;
    }
    proof { assert(entries@.take(i as int) =~= entries@); }
    Some(size)
}

proof fn wire_size_monotone(entries: Seq<Entry>, n: int)
    requires 0 <= n <= entries.len(),
    ensures wire_entries_size(entries.take(n)) <= wire_entries_size(entries),
    decreases entries.len() - n,
{
    if n == entries.len() {
        assert(entries.take(n) =~= entries);
    } else {
        assert(entries.drop_last().take(n) =~= entries.take(n));
        wire_size_monotone(entries.drop_last(), n);
    }
}

/// Used by the actual canonical encoder before allocating its output buffer.
pub(crate) fn reply_encoded_len(result: &Result<Applied, Error>) -> (out: Option<usize>)
    ensures match out {
        Some(n) => n as nat == reply_wire_size(*result) && n >= 4
            && n as int - 4 <= u32::MAX,
        None => reply_wire_size(*result) > usize::MAX
            || reply_wire_size(*result) > u32::MAX as nat + 4,
    },
{
    let size = match result {
        Err(_) => 10usize,
        Ok(applied) => match &applied.response {
            Response::Range { entries, .. } => 30usize.checked_add(wire_entries_len(entries.as_slice())?)?,
            Response::Put { previous } => match previous {
                Some(entry) => 18usize.checked_add(wire_entry_len(entry)?)?,
                None => 18,
            },
            Response::DeleteRange { previous, .. } => 29usize.checked_add(wire_entries_len(previous.as_slice())?)?,
        },
    };
    assert(size >= 4);
    if size - 4 > u32::MAX as usize { None } else { Some(size) }
}

// A position's logical output cardinality depends only on the operation
// shape and policy, never the admission-time map or revision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReplyShape {
    pub(crate) responses: usize,
    pub(crate) changes: usize,
    pub(crate) images: usize,
    pub(crate) scratch_entries: usize,
    pub(crate) fixed: usize,
    pub(crate) keys_only: bool,
}

spec fn min_count(a: nat, b: nat) -> nat { if a <= b { a } else { b } }

spec fn span_cap(exact: bool, count: nat) -> nat {
    if exact { min_count(1, count) } else { count }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReplyForm {
    Range { exact: bool, limit: i64, keys_only: bool, count_only: bool },
    Put { prev_kv: bool },
    DeleteRange { exact: bool, prev_kv: bool },
}

pub(crate) closed spec fn form_of(operation: &Operation<'_>) -> ReplyForm {
    match operation {
        Operation::Range { span, limit, keys_only, count_only } =>
            ReplyForm::Range { exact: span is Exact, limit: *limit, keys_only: *keys_only, count_only: *count_only },
        Operation::Put { prev_kv, .. } => ReplyForm::Put { prev_kv: *prev_kv },
        Operation::DeleteRange { span, prev_kv } =>
            ReplyForm::DeleteRange { exact: span is Exact, prev_kv: *prev_kv },
    }
}

pub(crate) fn reply_form(operation: &Operation<'_>) -> (out: ReplyForm)
    ensures out == form_of(operation),
{
    match operation {
        Operation::Range { span, limit, keys_only, count_only } =>
            ReplyForm::Range { exact: matches!(span, Span::Exact(_)), limit: *limit,
                keys_only: *keys_only, count_only: *count_only },
        Operation::Put { prev_kv, .. } => ReplyForm::Put { prev_kv: *prev_kv },
        Operation::DeleteRange { span, prev_kv } =>
            ReplyForm::DeleteRange { exact: matches!(span, Span::Exact(_)), prev_kv: *prev_kv },
    }
}

pub(crate) closed spec fn shape_of(form: ReplyForm, limits: Limits) -> ReplyShape {
    match form {
        ReplyForm::Range { exact, limit, keys_only, count_only } => {
            let scan = span_cap(exact, limits.scan_entries as nat);
            let n = if count_only || limit < 0 { 0nat }
                else if limit == 0 { scan } else { min_count(scan, limit as nat) };
            ReplyShape { responses: n as usize, changes: 0, images: 0,
                scratch_entries: 0, fixed: 30, keys_only }
        },
        ReplyForm::Put { prev_kv } =>
            ReplyShape { responses: if prev_kv { 1 } else { 0 }, changes: 1, images: 2,
                scratch_entries: 0, fixed: 18, keys_only: false },
        ReplyForm::DeleteRange { exact, prev_kv } => {
            let n = span_cap(exact, min_count(limits.scan_entries as nat, limits.delete_entries as nat));
            ReplyShape { responses: if prev_kv { n as usize } else { 0 },
                changes: n as usize, images: n as usize, scratch_entries: n as usize,
                fixed: 29, keys_only: false }
        },
    }
}

fn min_reply_count(a: usize, b: usize) -> (out: usize)
    ensures out as nat == min_count(a as nat, b as nat),
{
    if a <= b { a } else { b }
}

fn reply_span_cap(exact: bool, count: usize) -> (out: usize)
    ensures out as nat == span_cap(exact, count as nat),
{
    if exact { min_reply_count(1, count) } else { count }
}

pub(crate) fn reply_shape(form: ReplyForm, limits: Limits) -> (out: ReplyShape)
    ensures out == shape_of(form, limits),
{
    match form {
        ReplyForm::Range { exact, limit, keys_only, count_only } => {
            let scan = reply_span_cap(exact, limits.scan_entries);
            let n = if count_only || limit < 0 { 0 }
                else if limit != 0 && (limit as u128) < scan as u128 { limit as usize }
                else { scan };
            ReplyShape { responses: n, changes: 0, images: 0,
                scratch_entries: 0, fixed: 30, keys_only }
        },
        ReplyForm::Put { prev_kv } =>
            ReplyShape { responses: if prev_kv { 1 } else { 0 }, changes: 1, images: 2,
                scratch_entries: 0, fixed: 18, keys_only: false },
        ReplyForm::DeleteRange { exact, prev_kv } => {
            let n = reply_span_cap(exact, min_reply_count(limits.scan_entries, limits.delete_entries));
            ReplyShape { responses: if prev_kv { n } else { 0 },
                changes: n, images: n, scratch_entries: n, fixed: 29, keys_only: false }
        },
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LogicalReplyBound {
    pub(crate) shape: ReplyShape,
    pub(crate) response_bytes: usize,
    pub(crate) change_bytes: usize,
    pub(crate) frame_bytes: usize,
}

spec fn clipped_shape(form: ReplyForm, limits: Limits) -> ReplyShape {
    let s = shape_of(form, limits);
    let responses = min_count(s.responses as nat, (limits.response_bytes / 24) as nat);
    let images = min_count(s.images as nat, (limits.change_bytes / 24) as nat);
    let changes = if form is DeleteRange { min_count(s.changes as nat, images) } else { s.changes as nat };
    ReplyShape {
        responses: (if form is DeleteRange { min_count(responses, changes) } else { responses }) as usize,
        changes: changes as usize, images: images as usize,
        scratch_entries: (if form is DeleteRange { min_count(s.scratch_entries as nat, images) } else { s.scratch_entries as nat }) as usize,
        fixed: s.fixed, keys_only: s.keys_only,
    }
}

spec fn response_bound(shape: ReplyShape, limits: Limits, key_max: nat, value_max: nat) -> nat {
    min_count(limits.response_bytes as nat, shape.responses as nat *
        (key_max + if shape.keys_only { 24nat } else { value_max + 24 }))
}

spec fn change_bound(shape: ReplyShape, limits: Limits, key_max: nat, value_max: nat) -> nat {
    min_count(limits.change_bytes as nat, shape.images as nat * (key_max + value_max + 24))
}

pub(crate) closed spec fn logical_bound_matches(bound: LogicalReplyBound, form: ReplyForm, limits: Limits,
    key_max: usize, value_max: usize) -> bool
{
    let shape = clipped_shape(form, limits);
    &&& bound.shape == shape
    &&& bound.response_bytes as nat == response_bound(shape, limits, key_max as nat, value_max as nat)
    &&& bound.change_bytes as nat == change_bound(shape, limits, key_max as nat, value_max as nat)
    &&& bound.frame_bytes as nat == shape.fixed as nat + bound.response_bytes as nat
        + shape.responses as nat * if shape.keys_only { 5nat } else { 9nat }
    &&& bound.frame_bytes >= 4 && bound.frame_bytes as int - 4 <= u32::MAX
}

/// State-independent logical and encoded charge. Unrepresentable local
/// arithmetic conservatively refuses admission; no ordered result changes.
pub(crate) fn logical_reply_bound(form: ReplyForm, limits: Limits, key_max: usize, value_max: usize)
    -> (out: Option<LogicalReplyBound>)
    ensures out.is_some() ==> logical_bound_matches(out.unwrap(), form, limits, key_max, value_max),
{
    let mut shape = reply_shape(form, limits);
    shape.responses = min_reply_count(shape.responses, limits.response_bytes / 24);
    shape.images = min_reply_count(shape.images, limits.change_bytes / 24);
    if matches!(form, ReplyForm::DeleteRange { .. }) {
        shape.changes = min_reply_count(shape.changes, shape.images);
        shape.scratch_entries = min_reply_count(shape.scratch_entries, shape.images);
        shape.responses = min_reply_count(shape.responses, shape.changes);
    }
    assert(shape == clipped_shape(form, limits));
    let full_image = key_max.checked_add(value_max)?.checked_add(24)?;
    let response_image = if shape.keys_only { key_max.checked_add(24)? } else { full_image };
    let response_bytes = min_reply_count(shape.responses.checked_mul(response_image)?, limits.response_bytes);
    let change_bytes = min_reply_count(shape.images.checked_mul(full_image)?, limits.change_bytes);
    let frame_bytes = shape.fixed.checked_add(response_bytes)?
        .checked_add(shape.responses.checked_mul(if shape.keys_only { 5 } else { 9 })?)?;
    assert(frame_bytes >= 4);
    if frame_bytes - 4 > u32::MAX as usize { return None; }
    Some(LogicalReplyBound { shape, response_bytes, change_bytes, frame_bytes })
}

// Logical field-size invariant for a future canonical application owner.
// Its initial case follows from Application::new. It is preserved only by
// steps whose Put fields have been checked against the same negotiated maxima.
pub(crate) closed spec fn fields_bounded(app: &Application, key_max: usize, value_max: usize) -> bool {
    forall|key: Seq<u8>| #[trigger] app.model().entries.contains_key(key) ==>
        key.len() <= key_max && app.model().entries[key].value.len() <= value_max
}

pub(crate) closed spec fn put_fields_bounded(operation: &Operation<'_>, key_max: usize, value_max: usize) -> bool {
    match operation {
        Operation::Put { key, value, .. } => key@.len() <= key_max && value.view().len() <= value_max,
        _ => true,
    }
}

pub(crate) proof fn initial_fields_bounded(app: &Application, key_max: usize, value_max: usize)
    requires app.model() == crate::v16_application_model::initial(),
    ensures fields_bounded(app, key_max, value_max),
{
}

pub(crate) proof fn step_fields_bounded(before: &Application, after: &Application,
    operation: &Operation<'_>, result: Result<Applied, Error>, key_max: usize, value_max: usize)
    requires application_step(before, after, operation, result),
        fields_bounded(before, key_max, value_max), put_fields_bounded(operation, key_max, value_max),
    ensures fields_bounded(after, key_max, value_max),
{
    let old = before.model();
    let new = after.model();
    match result {
        Err(_) => assert(old == new),
        Ok(applied) => match operation {
            Operation::Range { .. } => assert(old == new),
            Operation::Put { key, value, prev_kv } => {
                assert(put_success(before, after, key@, value.view(), *prev_kv, applied));
                let expected = crate::v16_application_model::put(old, key@, value.view());
                assert(expected.status is Ok);
                assert(new == expected.next);
                assert forall|k: Seq<u8>| #[trigger] after.model().entries.contains_key(k)
                    implies k.len() <= key_max && after.model().entries[k].value.len() <= value_max by {
                    if k == key@ {
                        assert(new.entries[k].value == value.view());
                    } else {
                        assert(old.entries.contains_key(k));
                        assert(new.entries[k] == old.entries[k]);
                    }
                };
            },
            Operation::DeleteRange { span, prev_kv } => {
                assert(delete_range_success(before, after, span, *prev_kv, applied));
                let expected = crate::v16_application_model::delete(old, span.model());
                assert(expected.status is Ok);
                assert(new == expected.next);
                assert forall|k: Seq<u8>| #[trigger] after.model().entries.contains_key(k)
                    implies k.len() <= key_max && after.model().entries[k].value.len() <= value_max by {
                    assert(old.entries.contains_key(k));
                    assert(new.entries[k] == old.entries[k]);
                };
            },
        },
    }
}

// Inductive composition over the very trace returned by the full and
// non-origin batch loops. No arbitrary prestate is declared field-bounded.
spec fn input_fields_bounded(operations: Seq<Operation<'_>>, key_max: usize, value_max: usize) -> bool {
    forall|i: int| 0 <= i < operations.len() ==>
        #[trigger] put_fields_bounded(&operations[i], key_max, value_max)
}

spec fn preserves_batch_fields(before: &Application, after: &Application, operations: Seq<Operation<'_>>) -> bool {
    forall|key_max: usize, value_max: usize|
        #[trigger] fields_bounded(before, key_max, value_max)
        && input_fields_bounded(operations, key_max, value_max)
        ==> fields_bounded(after, key_max, value_max)
}

proof fn trace_fields_at(operations: Seq<Operation<'_>>, outcomes: Seq<Result<Applied, Error>>,
    trace: Seq<Application>, index: int, key_max: usize, value_max: usize)
    requires batch_steps(operations, outcomes, trace),
        0 <= index <= operations.len(),
        fields_bounded(&trace[0], key_max, value_max),
        input_fields_bounded(operations, key_max, value_max),
    ensures fields_bounded(&trace[index], key_max, value_max),
    decreases index,
{
    if index > 0 {
        let j = index - 1;
        trace_fields_at(operations, outcomes, trace, j, key_max, value_max);
        // Instantiate the trace's step trigger with exactly j and j+1.
        assert(application_step(&trace[j], &trace[j + 1], &operations[j], outcomes[j]));
        assert(put_fields_bounded(&operations[j], key_max, value_max));
        assert(j + 1 == index);
        step_fields_bounded(&trace[j], &trace[j + 1], &operations[j],
            outcomes[j], key_max, value_max);
    }
}

proof fn batch_preserves_fields(operations: Seq<Operation<'_>>, outcomes: Seq<Result<Applied, Error>>,
    trace: Seq<Application>)
    requires batch_steps(operations, outcomes, trace),
    ensures preserves_batch_fields(&trace[0], &trace.last(), operations),
{
    assert(trace.last() == trace[operations.len() as int]);
    assert forall|key_max: usize, value_max: usize|
        #[trigger] fields_bounded(&trace[0], key_max, value_max)
        && input_fields_bounded(operations, key_max, value_max)
        implies fields_bounded(&trace.last(), key_max, value_max) by {
        trace_fields_at(operations, outcomes, trace, operations.len() as int, key_max, value_max);
    };
}

proof fn exact_scan_bound(before: &Application, span: &Span<'_>)
    requires span is Exact,
    ensures crate::v16_application_model::range_count(before.model(), span.model()) <= 1,
{
    match span {
        Span::Exact(key) => {
            let matches = crate::v16_application_model::matching(before.model(), span.model());
            if before.model().entries.contains_key(key@) {
                assert(matches =~= set![key@]);
                assert(matches.len() == 1);
            } else {
                assert(matches =~= Set::<Seq<u8>>::empty());
                assert(matches.len() == 0);
            }
        },
        _ => {},
    }
}

pub(crate) closed spec fn result_counts(result: Result<Applied, Error>) -> (nat, nat) {
    match result {
        Err(_) => (0, 0),
        Ok(applied) => (
            match applied.response {
                Response::Range { entries, .. } => entries@.len(),
                Response::Put { previous } => if previous.is_some() { 1nat } else { 0nat },
                Response::DeleteRange { previous, .. } => previous@.len(),
            },
            applied.changes@.len(),
        ),
    }
}

/// Relate the pre-admission shape formula to a successful or failed
/// full application step; no keyspace-size assumption for cardinality.
pub(crate) proof fn step_reply_counts(before: &Application, after: &Application,
    operation: &Operation<'_>, result: Result<Applied, Error>)
    requires application_step(before, after, operation, result),
    ensures result_counts(result).0 <= shape_of(form_of(operation), before.policy()).responses,
        result_counts(result).1 <= shape_of(form_of(operation), before.policy()).changes,
{
    let shape = shape_of(form_of(operation), before.policy());
    if let Ok(applied) = result {
        match operation {
            Operation::Range { span, limit, keys_only, count_only } => {
                assert(range_success(before, span, *limit, *keys_only, *count_only, applied));
                if span is Exact { exact_scan_bound(before, span); }
                match applied.response {
                    Response::Range { entries, count, .. } => {
                        assert(count <= before.limits.scan_entries);
                        if !*count_only {
                            assert(crate::v16_application_model::range_keys(
                                before.model(), span.model(), *limit as int, response_keys(entries@)));
                            assert(response_keys(entries@).len() == entries@.len());
                        }
                        assert(entries@.len() <= count);
                        assert(entries@.len() <= shape.responses);
                    },
                    _ => {},
                }
            },
            Operation::Put { key, value, prev_kv } => {
                assert(put_success(before, after, key@, value.view(), *prev_kv, applied));
                match applied.response {
                    Response::Put { previous } => {
                        assert(put_previous(previous, crate::v16_application_model::put(
                            before.model(), key@, value.view()).previous, key@, *prev_kv));
                    },
                    _ => {},
                }
            },
            Operation::DeleteRange { span, prev_kv } => {
                assert(delete_range_success(before, after, span, *prev_kv, applied));
                if span is Exact {
                    exact_scan_bound(before, span);
                    let expected = crate::v16_application_model::delete(before.model(), span.model());
                    let keys = applied.changes@.map_values(|c: Change| match c.before {
                        Some(entry) => entry.key_view(), None => Seq::empty(),
                    });
                    assert(expected.removed.dom() =~= crate::v16_application_model::matching(before.model(), span.model()));
                    assert(keys.to_set() == expected.removed.dom());
                    keys.unique_seq_to_set();
                    assert(keys.len() == keys.to_set().len());
                    assert(applied.changes@.len() <= 1);
                }
                assert(applied.changes@.len() <= shape.changes);
            },
        }
    }
}

spec fn optional_images(entry: Option<Entry>) -> Seq<Entry> {
    match entry { Some(e) => seq![e], None => Seq::empty() }
}

spec fn response_images(applied: Applied) -> Seq<Entry> {
    match applied.response {
        Response::Range { entries, .. } => entries@,
        Response::Put { previous } => optional_images(previous),
        Response::DeleteRange { previous, .. } => previous@,
    }
}

spec fn change_images(applied: Applied) -> Seq<Entry> {
    match applied.response {
        Response::Range { .. } => Seq::empty(),
        Response::Put { .. } => optional_images(applied.changes@[0].before)
            + optional_images(applied.changes@[0].after),
        Response::DeleteRange { .. } => deletion_images(applied.changes@),
    }
}

spec fn image_fields_fit(entry: Entry, key_max: usize, value_max: usize, keys_only: bool) -> bool {
    entry.key_view().len() <= key_max && entry.logical().value.len() <= value_max
        && (keys_only ==> entry.value.is_none())
}

proof fn images_charge_bounds(entries: Seq<Entry>, key_max: usize, value_max: usize, keys_only: bool)
    requires forall|i: int| 0 <= i < entries.len() ==>
        image_fields_fit(#[trigger] entries[i], key_max, value_max, keys_only),
    ensures
        24 * entries.len() <= entry_bytes(entries),
        entry_bytes(entries) <= entries.len() *
            (key_max as nat + if keys_only { 24nat } else { value_max as nat + 24 }),
        wire_entries_size(entries) <= entry_bytes(entries) + entries.len() *
            if keys_only { 5nat } else { 9nat },
    decreases entries.len(),
{
    if entries.len() > 0 {
        let prefix = entries.drop_last();
        assert forall|i: int| 0 <= i < prefix.len() implies
            image_fields_fit(#[trigger] prefix[i], key_max, value_max, keys_only) by {
            assert(prefix[i] == entries[i]);
        };
        images_charge_bounds(prefix, key_max, value_max, keys_only);
        let last = entries.last();
        assert(last == entries[entries.len() - 1]);
        assert(image_fields_fit(last, key_max, value_max, keys_only));
        let cap = key_max as nat + if keys_only { 24nat } else { value_max as nat + 24 };
        assert(image_bytes(last) <= cap);
        assert(image_bytes(last) >= 24);
        assert(wire_entry_size(last) <= image_bytes(last) + if keys_only { 5nat } else { 9nat });
        assert(prefix.len() + 1 == entries.len());
        vstd::arithmetic::mul::lemma_mul_is_distributive_add_other_way(cap as int, prefix.len() as int, 1);
        vstd::arithmetic::mul::lemma_mul_basics_4(cap as int);
        assert(prefix.len() * cap + cap == entries.len() * cap);
    }
}

pub(crate) closed spec fn result_logical_bytes(result: Result<Applied, Error>) -> (nat, nat) {
    match result {
        Ok(applied) => (entry_bytes(response_images(applied)), entry_bytes(change_images(applied))),
        Err(_) => (0, 0),
    }
}

/// Logical reservation soundness for the full application transition. The
/// field-bounded prestate is inductive from empty under the same validated
/// command limits; it is not an assumption about arbitrary Application users.
pub(crate) proof fn step_reply_logical_bound(before: &Application, after: &Application,
    operation: &Operation<'_>, result: Result<Applied, Error>,
    key_max: usize, value_max: usize, bound: LogicalReplyBound)
    requires application_step(before, after, operation, result),
        fields_bounded(before, key_max, value_max), put_fields_bounded(operation, key_max, value_max),
        logical_bound_matches(bound, form_of(operation), before.policy(), key_max, value_max),
    ensures result_counts(result).0 <= bound.shape.responses,
        result_counts(result).1 <= bound.shape.changes,
        result_logical_bytes(result).0 <= bound.response_bytes,
        result_logical_bytes(result).1 <= bound.change_bytes,
        reply_wire_size(result) <= bound.frame_bytes,
{
    let form = form_of(operation);
    let limits = before.policy();
    let shape = shape_of(form, limits);
    step_reply_counts(before, after, operation, result);
    step_fields_bounded(before, after, operation, result, key_max, value_max);
    if let Ok(applied) = result {
        let replies = response_images(applied);
        let images = change_images(applied);
        let old = before.model();
        match operation {
            Operation::Range { span, limit, keys_only, count_only } => {
                assert(range_success(before, span, *limit, *keys_only, *count_only, applied));
                match applied.response {
                    Response::Range { entries, .. } => {
                        assert forall|i: int| 0 <= i < replies.len() implies
                            image_fields_fit(#[trigger] replies[i], key_max, value_max, shape.keys_only) by {
                            let entry = replies[i];
                            assert(entry == entries@[i]);
                            let k = entry.key_view();
                            assert(before.entries@.contains_key(k));
                            assert(projected_entry(entry, (k, before.entries@[k]), *keys_only));
                            assert(old.entries.contains_key(k));
                            assert(old.entries[k] == before.entries@[k].logical());
                        };
                        assert(images.len() == 0);
                    },
                    _ => {},
                }
            },
            Operation::DeleteRange { span, prev_kv } => {
                assert(delete_range_success(before, after, span, *prev_kv, applied));
                let expected = crate::v16_application_model::delete(old, span.model());
                match applied.response {
                    Response::DeleteRange { previous, .. } => {
                        assert forall|i: int| 0 <= i < replies.len() implies
                            image_fields_fit(#[trigger] replies[i], key_max, value_max, false) by {
                            let entry = replies[i];
                            assert(entry == previous@[i]);
                            let k = entry.key_view();
                            let keys = applied.changes@.map_values(|c: Change| match c.before {
                                Some(e) => e.key_view(), None => Seq::empty(),
                            });
                            assert(k == keys[i]);
                            keys.to_set_ensures();
                            assert(keys.to_set().contains(k));
                            assert(expected.removed.contains_key(k));
                            assert(entry.logical() == expected.removed[k]);
                            assert(old.entries.contains_key(k));
                            assert(old.entries[k] == expected.removed[k]);
                        };
                        assert forall|i: int| 0 <= i < images.len() implies
                            image_fields_fit(#[trigger] images[i], key_max, value_max, false) by {
                            let c = applied.changes@[i];
                            assert(c.before.is_some());
                            let entry = images[i];
                            assert(entry == c.before.unwrap());
                            let k = entry.key_view();
                            assert(expected.removed.contains_key(k));
                            assert(entry.logical() == expected.removed[k]);
                            assert(old.entries.contains_key(k));
                            assert(old.entries[k] == expected.removed[k]);
                        };
                        assert(images.len() == applied.changes@.len());
                    },
                    _ => {},
                }
            },
            Operation::Put { key, value, prev_kv } => {
                assert(put_success(before, after, key@, value.view(), *prev_kv, applied));
                let expected = crate::v16_application_model::put(old, key@, value.view());
                let c = applied.changes@[0];
                assert(put_error(old, limits, key@, value.view(), *prev_kv).is_none());
                let present = old.entries.contains_key(key@);
                let old_bytes = if present { key@.len() + old.entries[key@].value.len() + 24 } else { 0nat };
                let new_bytes = key@.len() + value.view().len() + 24;
                assert(old_bytes + new_bytes <= limits.change_bytes);
                assert(c.after.is_some());
                let new_entry = c.after.unwrap();
                assert(new_entry.key_view() == key@);
                assert(new_entry.logical().value == value.view());
                assert(image_fields_fit(new_entry, key_max, value_max, false));
                assert(image_bytes(new_entry) == new_bytes);
                assert(put_previous(c.before, expected.previous, key@, true));
                if let Some(entry) = c.before {
                    assert(present);
                    assert(entry.key_view() == key@);
                    assert(entry.logical() == old.entries[key@]);
                    assert(image_fields_fit(entry, key_max, value_max, false));
                    assert(image_bytes(entry) == old_bytes);
                    assert(images =~= seq![entry, new_entry]);
                } else {
                    assert(!present);
                    assert(images =~= seq![new_entry]);
                }
                assert forall|i: int| 0 <= i < images.len() implies
                    image_fields_fit(#[trigger] images[i], key_max, value_max, false) by {
                    if c.before.is_some() && i == 0 {
                        assert(images[i] == c.before.unwrap());
                    } else {
                        assert(images[i] == new_entry);
                    }
                };
                reveal_with_fuel(entry_bytes, 3);
                assert(entry_bytes(images) == old_bytes + new_bytes);
                match applied.response {
                    Response::Put { previous } => {
                        assert(put_previous(previous, expected.previous, key@, *prev_kv));
                        if let Some(entry) = previous {
                            assert(*prev_kv && present);
                            assert(entry.key_view() == key@);
                            assert(entry.logical() == old.entries[key@]);
                            assert(image_fields_fit(entry, key_max, value_max, false));
                            assert(replies =~= seq![entry]);
                            assert(image_bytes(entry) == old_bytes);
                            assert(old_bytes <= limits.response_bytes);
                        } else {
                            assert(replies.len() == 0);
                        }
                        assert forall|i: int| 0 <= i < replies.len() implies
                            image_fields_fit(#[trigger] replies[i], key_max, value_max, false) by {
                            assert(i == 0);
                            assert(replies[i] == previous.unwrap());
                        };
                    },
                    _ => {},
                }
            },
        }
        assert(replies.len() == result_counts(result).0);
        assert(images.len() <= shape.images);
        assert(entry_bytes(replies) <= limits.response_bytes);
        assert(entry_bytes(images) <= limits.change_bytes);
        images_charge_bounds(replies, key_max, value_max, shape.keys_only);
        images_charge_bounds(images, key_max, value_max, false);
        assert(replies.len() <= limits.response_bytes / 24);
        assert(images.len() <= limits.change_bytes / 24);
        assert(replies.len() <= bound.shape.responses);
        assert(applied.changes@.len() <= bound.shape.changes);
        assert(images.len() <= bound.shape.images);
        let response_cap = key_max as nat + if shape.keys_only { 24nat } else { value_max as nat + 24 };
        let image_cap = key_max as nat + value_max as nat + 24;
        vstd::arithmetic::mul::lemma_mul_inequality(replies.len() as int, bound.shape.responses as int, response_cap as int);
        vstd::arithmetic::mul::lemma_mul_inequality(images.len() as int, bound.shape.images as int, image_cap as int);
        assert(entry_bytes(replies) <= bound.response_bytes);
        assert(entry_bytes(images) <= bound.change_bytes);
        if let Response::Put { previous } = applied.response {
            reveal_with_fuel(wire_entries_size, 2);
        }
        assert(reply_wire_size(result) == shape.fixed as nat + wire_entries_size(replies));
    } else {
        assert(reply_wire_size(result) == 10);
        assert(shape.fixed >= 10);
    }
}

spec fn image_bytes(entry: Entry) -> nat {
    entry.key_view().len() + entry.logical().value.len() + 24
}

spec fn entry_bytes(entries: Seq<Entry>) -> nat
    decreases entries.len(),
{
    if entries.len() == 0 { 0 } else { entry_bytes(entries.drop_last()) + image_bytes(entries.last()) }
}

spec fn deletion_images(changes: Seq<Change>) -> Seq<Entry> {
    changes.map_values(|c: Change| c.before->0)
}

proof fn equal_entry_charges(left: Seq<Entry>, right: Seq<Entry>)
    requires left.len() == right.len(),
        forall|i: int| 0 <= i < left.len() ==> image_bytes(#[trigger] left[i]) == image_bytes(#[trigger] right[i]),
    ensures entry_bytes(left) == entry_bytes(right),
    decreases left.len(),
{
    if left.len() > 0 {
        let l = left.drop_last();
        let r = right.drop_last();
        assert forall|i: int| 0 <= i < l.len() implies image_bytes(#[trigger] l[i]) == image_bytes(#[trigger] r[i]) by {
            assert(l[i] == left[i] && r[i] == right[i]);
        };
        equal_entry_charges(l, r);
    }
}

spec fn scanned_bytes(pairs: Seq<(Seq<u8>, Stored)>, keys_only: bool) -> nat
    decreases pairs.len(),
{
    if pairs.len() == 0 { 0 } else {
        let last = pairs.last();
        scanned_bytes(pairs.drop_last(), keys_only) + last.0.len()
            + if keys_only { 24 } else { last.1.value.view().len() + 24 }
    }
}

proof fn scanned_bytes_step(pairs: Seq<(Seq<u8>, Stored)>, i: int, keys_only: bool)
    requires 0 <= i < pairs.len(),
    ensures scanned_bytes(pairs.take(i + 1), keys_only) == scanned_bytes(pairs.take(i), keys_only)
        + pairs[i].0.len() + if keys_only { 24 } else { pairs[i].1.value.view().len() + 24 },
{
    assert(pairs.take(i + 1).drop_last() =~= pairs.take(i));
    assert(pairs.take(i + 1).last() == pairs[i]);
}

spec fn scan_is_model(app: &Application, span: &Span<'_>, pairs: Seq<(Seq<u8>, Stored)>) -> bool {
    &&& scan_keys(pairs).to_set() == crate::v16_application_model::matching(app.model(), span.model())
    &&& forall|i: int| 0 <= i < pairs.len() ==> {
        let pair = #[trigger] pairs[i];
        app.entries@.contains_key(pair.0) && app.entries@[pair.0] == pair.1
    }
    &&& forall|i: int, j: int| #![trigger pairs[i], pairs[j]]
        0 <= i < j < pairs.len() ==> crate::v16_application_model::lex_lt(pairs[i].0, pairs[j].0)
}

proof fn range_key_prefix(
    state: crate::v16_application_model::Keyspace,
    span: crate::v16_application_model::Span,
    all: Seq<Seq<u8>>,
    limit: int,
    len: int,
)
    requires
        crate::v16_application_model::span_valid(span),
        0 <= limit <= i64::MAX,
        all.to_set() == crate::v16_application_model::matching(state, span),
        forall|i: int, j: int| #![trigger all[i], all[j]]
            0 <= i < j < all.len() ==> crate::v16_application_model::lex_lt(all[i], all[j]),
        len == result_len(all.len() as int, limit, false),
    ensures
        all.len() == crate::v16_application_model::range_count(state, span),
        crate::v16_application_model::range_keys(state, span, limit, all.take(len)),
{
    assert forall|i: int, j: int| #![trigger all[i], all[j]]
        0 <= i < j < all.len() implies all[i] != all[j] by {
        if all[i] == all[j] {
            crate::v16_index::lex_irreflexive(all[i]);
        }
    };
    assert(all.no_duplicates());
    all.unique_seq_to_set();
    all.to_set_ensures();
    let prefix = all.take(len);
    assert(prefix.no_duplicates());
    assert forall|i: int| 0 <= i < prefix.len() implies all.to_set().contains(#[trigger] prefix[i]) by {
        assert(prefix[i] == all[i]);
    };
    assert forall|key: Seq<u8>| #[trigger] all.to_set().contains(key) && !prefix.contains(key)
        implies forall|i: int| 0 <= i < prefix.len() ==>
            crate::v16_application_model::lex_lt(#[trigger] prefix[i], key) by {
        let k = choose|k: int| 0 <= k < all.len() && #[trigger] all[k] == key;
        if k < len { assert(prefix[k] == key); }
        assert(k >= len);
    };
}

spec fn delete_plan_ok(
    source: Map<Seq<u8>, Stored>,
    staged: Seq<Entry>,
    keys: Seq<Seq<u8>>,
    expected: crate::v16_application_model::DeleteOutcome,
    revision: i64,
) -> bool {
    &&& expected.status is Ok
    &&& revision as int == expected.next.revision
    &&& keys == response_keys(staged)
    &&& keys.to_set() == expected.removed.dom()
    &&& keys.no_duplicates()
    &&& forall|i: int, j: int| #![trigger keys[i], keys[j]]
        0 <= i < j < keys.len() ==> crate::v16_application_model::lex_lt(keys[i], keys[j])
    &&& forall|i: int| 0 <= i < staged.len() ==> {
        let entry = #[trigger] staged[i];
        expected.removed.contains_key(entry.key_view())
            && entry.logical() == expected.removed[entry.key_view()] && entry.value.is_some()
    }
    &&& project(source.remove_keys(keys.to_set())) == expected.next.entries
}

spec fn index_matches(entries: Map<Seq<u8>, Stored>, span: crate::v16_application_model::Span) -> Set<Seq<u8>> {
    if span.unbounded || span.end.is_some() {
        crate::v16_index::keys_in(entries, span.start, span.end)
    } else if entries.contains_key(span.start) {
        set![span.start]
    } else {
        Set::empty()
    }
}

proof fn model_matches(state: crate::v16_application_model::Keyspace, entries: Map<Seq<u8>, Stored>, span: crate::v16_application_model::Span)
    requires state.entries == project(entries), !span.unbounded || span.end.is_none(),
    ensures crate::v16_application_model::matching(state, span) == index_matches(entries, span),
{
    let left = crate::v16_application_model::matching(state, span);
    let right = index_matches(entries, span);
    assert forall|k: Seq<u8>| #[trigger] left.contains(k) <==> #[trigger] right.contains(k) by {
        assert(crate::v16_index::lex_lt(span.start, k) == crate::v16_application_model::lex_lt(span.start, k));
        if let Some(end) = span.end {
            assert(crate::v16_index::lex_lt(k, end) == crate::v16_application_model::lex_lt(k, end));
        }
    };
    assert(left =~= right);
}

spec fn put_previous(
    actual: Option<Entry>,
    expected: Option<crate::v16_application_model::Entry>,
    key: Seq<u8>,
    enabled: bool,
) -> bool {
    match (actual, expected) {
        (Some(entry), Some(previous)) => enabled && entry.key_view() == key
            && entry.logical() == previous && entry.value.is_some(),
        (None, None) => true,
        (None, Some(_)) => !enabled,
        (Some(_), None) => false,
    }
}

spec fn put_error(
    state: crate::v16_application_model::Keyspace,
    limits: Limits,
    key: Seq<u8>,
    value: Seq<u8>,
    prev_kv: bool,
) -> Option<Error> {
    let present = state.entries.contains_key(key);
    let old = state.entries[key];
    let old_bytes = if present { key.len() + old.value.len() + 24 } else { 0nat };
    let new_bytes = key.len() + value.len() + 24;
    if key.len() == 0 {
        Some(Error::EmptyKey)
    } else if state.revision < 0 || state.revision == i64::MAX {
        Some(Error::CounterExhausted)
    } else if old_bytes > limits.change_bytes {
        Some(Error::ChangeLimit)
    } else if prev_kv && old_bytes > limits.response_bytes {
        Some(Error::ResponseLimit)
    } else if present && (old.version < 0 || old.version == i64::MAX) {
        Some(Error::CounterExhausted)
    } else if old_bytes + new_bytes > limits.change_bytes {
        Some(Error::ChangeLimit)
    } else {
        None
    }
}

// Keep the scalar capacity arithmetic out of the index/sequence loop's
// large SMT context. These facts concern only the next successful image.
proof fn range_growth_room(shape: ReplyShape, limits: Limits, exact: bool,
    limit: i64, keys_only: bool, count: nat, produced: nat,
    charged: nat, maximum: usize)
    requires
        shape == shape_of(ReplyForm::Range {
            exact, limit, keys_only, count_only: false,
        }, limits),
        count == produced + 1, count <= limits.scan_entries,
        exact ==> count <= 1,
        limit >= 0, limit == 0 || produced < limit,
        24 * count <= charged, charged <= limits.response_bytes,
        maximum as nat == min_count(shape.responses as nat, (limits.response_bytes / 24) as nat),
    ensures produced < maximum,
{
    assert(produced < shape.responses);
    assert(produced < limits.response_bytes / 24);
}

// Isolate sequence extension and its accounting from the cursor loop.
proof fn append_projected_entry(prior: Seq<Entry>, next: Seq<Entry>,
    all: Seq<(Seq<u8>, Stored)>, entry: Entry, keys_only: bool)
    requires
        next == prior.push(entry), prior.len() < all.len(),
        forall|i: int| 0 <= i < prior.len() ==> projected_entry(#[trigger] prior[i], all[i], keys_only),
        projected_entry(entry, all[prior.len() as int], keys_only),
    ensures
        forall|i: int| 0 <= i < next.len() ==> projected_entry(#[trigger] next[i], all[i], keys_only),
        entry_bytes(next) == entry_bytes(prior) + image_bytes(entry),
{
    assert(next.drop_last() =~= prior);
    assert(next.last() == entry);
    reveal_with_fuel(entry_bytes, 2);
    assert forall|i: int| 0 <= i < next.len() implies projected_entry(#[trigger] next[i], all[i], keys_only) by {
        if i < prior.len() {
            assert(next[i] == prior[i]);
        } else {
            assert(i == prior.len());
            assert(next[i] == entry);
        }
    }
}

// Grow only on demand, with a policy-bounded requested capacity. The
// pinned Vec specification models contents, not allocator capacity.
// Moving entries through push preserves their owners without cloning.
fn bounded_entry_push(
    mut entries: Vec<Entry>, requested: usize, maximum: usize, entry: Entry,
) -> (out: (Vec<Entry>, usize))
    requires entries@.len() <= requested, requested <= maximum,
        entries@.len() < maximum,
    ensures out.0@ == entries@.push(entry), out.0@.len() <= out.1,
        requested <= out.1, out.1 <= maximum,
{
    if entries.len() < requested {
        entries.push(entry);
        return (entries, requested);
    }
    let target = if requested == 0 { 1 }
        else if requested > maximum - requested { maximum }
        else { requested + requested };
    assert(requested < target && target <= maximum);
    let count = entries.len();
    let ghost prior = entries@;
    let mut pending = entries.into_iter();
    let mut next = Vec::with_capacity(target);
    let mut i = 0;
    while i < count
        invariant
            i <= count, count == prior.len(), count < target,
            next@ == prior.take(i as int),
            vstd::std_specs::iter::IteratorSpec::remaining(&pending) == prior.skip(i as int),
        decreases count - i,
    {
        let item = pending.next().unwrap();
        next.push(item);
        proof {
            assert(item == prior[i as int]);
            assert(prior.take(i as int + 1) =~= prior.take(i as int).push(item));
        }
        i += 1;
    }
    proof { assert(next@ =~= prior); }
    next.push(entry);
    (next, target)
}

impl Application {
    pub closed spec fn policy(&self) -> Limits {
        self.limits
    }

    pub closed spec fn model(&self) -> crate::v16_application_model::Keyspace {
        crate::v16_application_model::Keyspace {
            revision: self.revision as int,
            entries: project(self.entries@),
        }
    }

    fn matching<'a>(&'a self, span: &Span<'_>) -> (cursor: Scan<'a>)
        ensures
            scan_keys(cursor@).to_set() == crate::v16_application_model::matching(self.model(), span.model()),
            forall|i: int| 0 <= i < cursor@.len() ==> {
                let pair = #[trigger] cursor@[i];
                self.entries@.contains_key(pair.0) && self.entries@[pair.0] == pair.1
            },
            forall|i: int, j: int| #![trigger cursor@[i], cursor@[j]]
                0 <= i < j < cursor@.len() ==> crate::v16_application_model::lex_lt(cursor@[i].0, cursor@[j].0),
    {
        proof { model_matches(self.model(), self.entries@, span.model()); }
        match span {
            Span::Exact(key) => {
                let cursor = Scan::Exact(self.entries.get(key));
                proof {
                    if self.entries@.contains_key((*key)@) {
                        assert(scan_keys(cursor@) =~= seq![(*key)@]);
                        Seq::<Seq<u8>>::empty().lemma_push_to_set_commute((*key)@);
                        assert(scan_keys(cursor@).to_set() =~= set![(*key)@]);
                    } else {
                        assert(scan_keys(cursor@) =~= Seq::<Seq<u8>>::empty());
                        assert(scan_keys(cursor@).to_set() =~= Set::<Seq<u8>>::empty());
                    }
                }
                cursor
            },
            Span::HalfOpen { start, end } => {
                let end = end_bytes(end);
                if bytes_lt(start, end) {
                    Scan::Interval(self.entries.range(start, Some(end)))
                } else {
                    proof { crate::v16_index::reversed_keys_empty(self.entries@, (*start)@, end@); }
                    Scan::Exact(None)
                }
            },
            Span::From(start) => Scan::Interval(self.entries.range(start, None)),
        }
    }

    spec fn range_error(&self, span: &Span<'_>, limit: i64, keys_only: bool, count_only: bool, error: Error) -> bool {
        match error {
            Error::InvalidSpan => span.model().start.len() == 0,
            Error::InvalidLimit => span.model().start.len() > 0 && limit < 0,
            Error::ScanLimit => crate::v16_application_model::range_count(self.model(), span.model()) > self.limits.scan_entries,
            Error::ResponseLimit => !count_only && exists|pairs: Seq<(Seq<u8>, Stored)>, i: int|
                scan_is_model(self, span, pairs) && 0 <= i < pairs.len()
                    && i < self.limits.scan_entries && (limit == 0 || i < limit)
                    && #[trigger] scanned_bytes(pairs.take(i + 1), keys_only) > self.limits.response_bytes,
            _ => false,
        }
    }

    fn range(
        &self,
        span: &Span<'_>,
        limit: i64,
        keys_only: bool,
        count_only: bool,
    ) -> (out: Result<Applied, Error>)
        ensures match out {
            Ok(applied) => range_success(self, span, limit, keys_only, count_only, applied),
            Err(error) => self.range_error(span, limit, keys_only, count_only, error),
        },
    {
        self.range_reusing_entries(span, limit, keys_only, count_only, Vec::new(), 0).0
    }

    fn range_reusing_entries(
        &self,
        span: &Span<'_>,
        limit: i64,
        keys_only: bool,
        count_only: bool,
        mut entries: Vec<Entry>,
        mut requested: usize,
    ) -> (out: (Result<Applied, Error>, usize))
        requires entries@.len() == 0,
        ensures
            out.1 <= self.limits.response_bytes / 24,
            match out.0 {
                Ok(applied) => range_success(self, span, limit, keys_only, count_only, applied),
                Err(error) => self.range_error(span, limit, keys_only, count_only, error),
            },
    {
        if span.start().is_empty() { return (Err(Error::InvalidSpan), 0); }
        if limit < 0 { return (Err(Error::InvalidLimit), 0); }
        let shape = reply_shape(ReplyForm::Range {
            exact: matches!(span, Span::Exact(_)), limit, keys_only, count_only,
        }, self.limits);
        let maximum = min_reply_count(shape.responses, self.limits.response_bytes / 24);
        // Retained request sizes are never carried into a smaller shape.
        // The Vec model proves logical contents, not physical allocator slack.
        if requested > maximum {
            entries = Vec::new();
            requested = 0;
        }
        let mut response_bytes = 0;
        let mut count = 0;
        let mut scan = self.matching(span);
        let ghost all = scan@;
        proof {
            if span is Exact { exact_scan_bound(self, span); }
            range_key_prefix(self.model(), span.model(), scan_keys(all), limit as int,
                result_len(all.len() as int, limit as int, false));
        }
        loop
            invariant
                crate::v16_application_model::span_valid(span.model()),
                limit >= 0,
                all.len() == crate::v16_application_model::range_count(self.model(), span.model()),
                scan_keys(all).to_set() == crate::v16_application_model::matching(self.model(), span.model()),
                forall|i: int, j: int| #![trigger all[i], all[j]]
                    0 <= i < j < all.len() ==> crate::v16_application_model::lex_lt(all[i].0, all[j].0),
                forall|i: int| 0 <= i < all.len() ==> {
                    let pair = #[trigger] all[i];
                    self.entries@.contains_key(pair.0) && self.entries@[pair.0] == pair.1
                },
                count <= all.len(), count <= self.limits.scan_entries,
                scan@ == all.skip(count as int),
                entries@.len() == result_len(count as int, limit as int, count_only),
                shape == shape_of(ReplyForm::Range {
                    exact: span is Exact, limit, keys_only, count_only,
                }, self.limits),
                span is Exact ==> all.len() <= 1,
                maximum as nat == min_count(shape.responses as nat, (self.limits.response_bytes / 24) as nat),
                entries@.len() <= requested, requested <= maximum,
                maximum <= self.limits.response_bytes / 24,
                24 * entries@.len() <= response_bytes,
                response_bytes == entry_bytes(entries@), response_bytes <= self.limits.response_bytes,
                response_bytes == scanned_bytes(all.take(entries@.len() as int), keys_only),
                forall|i: int| 0 <= i < entries@.len() ==> projected_entry(#[trigger] entries@[i], all[i], keys_only),
            decreases scan@.len(),
        {
            let next = scan.next();
            let Some((key, stored)) = next else {
                proof {
                    assert(count == all.len());
                    if !count_only {
                        range_key_prefix(self.model(), span.model(), scan_keys(all), limit as int, entries@.len() as int);
                        assert(response_keys(entries@) =~= scan_keys(all).take(entries@.len() as int));
                    }
                }
                return (Ok(Applied {
                    revision: self.revision,
                    response: Response::Range { more: !count_only && entries.len() < count, entries, count },
                    changes: Vec::new(),
                }), requested);
            };
            if count == self.limits.scan_entries { return (Err(Error::ScanLimit), 0); }
            let ghost index = count as int;
            count += 1;
            if !count_only && (limit == 0 || (entries.len() as u128) < limit as u128) {
                let value_len = if keys_only { 0 } else { stored.value.as_slice().len() };
                let next_bytes = charge_entry(response_bytes, key_bytes(key).len(), value_len, self.limits.response_bytes);
                proof {
                    assert(index == entries@.len());
                    scanned_bytes_step(all, index, keys_only);
                }
                let Some(next_bytes) = next_bytes else {
                    proof {
                        assert(scan_is_model(self, span, all));
                        assert(scanned_bytes(all.take(index + 1), keys_only) > self.limits.response_bytes);
                    }
                    return (Err(Error::ResponseLimit), 0);
                };
                response_bytes = next_bytes;
                let ghost before = entries@;
                let entry = stored.entry(key, keys_only);
                proof {
                    assert(count as nat == entries@.len() + 1);
                    assert(24 * count <= response_bytes);
                    assert(span is Exact ==> count <= 1);
                    range_growth_room(shape, self.limits, span is Exact, limit,
                        keys_only, count as nat, entries@.len(), response_bytes as nat, maximum);
                }
                let grown = bounded_entry_push(entries, requested, maximum, entry);
                entries = grown.0;
                requested = grown.1;
                proof {
                    assert(index == before.len());
                    assert(projected_entry(entry, all[index], keys_only));
                    append_projected_entry(before, entries@, all, entry, keys_only);
                }
            }


        }


    }

    spec fn delete_plan_error(&self, span: &Span<'_>, prev_kv: bool, error: Error) -> bool {
        match error {
            Error::ScanLimit => crate::v16_application_model::range_count(self.model(), span.model()) > self.limits.scan_entries,
            Error::DeleteLimit => crate::v16_application_model::range_count(self.model(), span.model()) > self.limits.delete_entries,
            Error::ResponseLimit => prev_kv && exists|pairs: Seq<(Seq<u8>, Stored)>, i: int|
                scan_is_model(self, span, pairs) && 0 <= i < pairs.len()
                    && i < self.limits.scan_entries && i < self.limits.delete_entries
                    && #[trigger] scanned_bytes(pairs.take(i + 1), false) > self.limits.response_bytes,
            Error::InvalidSpan => span.model().start.len() == 0,
            Error::ChangeLimit => exists|pairs: Seq<(Seq<u8>, Stored)>, i: int|
                scan_is_model(self, span, pairs) && 0 <= i < pairs.len()
                    && i < self.limits.scan_entries && i < self.limits.delete_entries
                    && #[trigger] scanned_bytes(pairs.take(i + 1), false) > self.limits.change_bytes,
            _ => false,
        }
    }

    fn plan_delete(&self, span: &Span<'_>, prev_kv: bool,
        mut matches: Vec<Entry>, mut requested: usize) -> (out: Result<(Vec<Entry>, usize), Error>)
        requires matches@.len() == 0,
        ensures match out {
            Ok((matches, requested)) => {
                let keys = response_keys(matches@);
                &&& crate::v16_application_model::span_valid(span.model())
                &&& keys.to_set() == crate::v16_application_model::matching(self.model(), span.model())
                &&& keys.no_duplicates()
                &&& forall|i: int, j: int| #![trigger keys[i], keys[j]]
                    0 <= i < j < keys.len() ==> crate::v16_application_model::lex_lt(keys[i], keys[j])
                &&& matches@.len() <= requested
                &&& requested <= self.limits.scan_entries
                &&& requested <= self.limits.delete_entries
                &&& requested <= self.limits.change_bytes / 24
                &&& matches@.len() <= self.limits.scan_entries
                &&& matches@.len() <= self.limits.delete_entries
                &&& entry_bytes(matches@) <= self.limits.change_bytes
                &&& (prev_kv ==> entry_bytes(matches@) <= self.limits.response_bytes)
                &&& forall|i: int| 0 <= i < matches@.len() ==> {
                    let entry = #[trigger] matches@[i];
                    self.entries@.contains_key(entry.key_view()) &&
                        projected_entry(entry, (entry.key_view(), self.entries@[entry.key_view()]), false)
                }
            },
            Err(error) => self.delete_plan_error(span, prev_kv, error),
        },
    {
        if span.start().is_empty() { return Err(Error::InvalidSpan); }
        let shape = reply_shape(ReplyForm::DeleteRange {
            exact: matches!(span, Span::Exact(_)), prev_kv,
        }, self.limits);
        let maximum = min_reply_count(shape.scratch_entries, self.limits.change_bytes / 24);
        if requested > maximum {
            matches = Vec::new();
            requested = 0;
        }
        let mut change_bytes = 0;
        let mut response_bytes = 0;
        let mut scan = self.matching(span);
        let ghost all = scan@;
        proof {
            if span is Exact { exact_scan_bound(self, span); }
            range_key_prefix(self.model(), span.model(), scan_keys(all), 0, all.len() as int);
        }
        loop
            invariant
                crate::v16_application_model::span_valid(span.model()),
                all.len() == crate::v16_application_model::range_count(self.model(), span.model()),
                scan_keys(all).to_set() == crate::v16_application_model::matching(self.model(), span.model()),
                scan_keys(all).no_duplicates(),
                forall|i: int, j: int| #![trigger all[i], all[j]]
                    0 <= i < j < all.len() ==> crate::v16_application_model::lex_lt(all[i].0, all[j].0),
                forall|i: int| 0 <= i < all.len() ==> {
                    let pair = #[trigger] all[i];
                    self.entries@.contains_key(pair.0) && self.entries@[pair.0] == pair.1
                },
                matches@.len() <= all.len(),
                matches@.len() <= self.limits.scan_entries,
                matches@.len() <= self.limits.delete_entries,
                shape == shape_of(ReplyForm::DeleteRange {
                    exact: span is Exact, prev_kv,
                }, self.limits),
                span is Exact ==> all.len() <= 1,
                maximum as nat == min_count(shape.scratch_entries as nat, (self.limits.change_bytes / 24) as nat),
                matches@.len() <= requested, requested <= maximum,
                24 * matches@.len() <= change_bytes,
                scan@ == all.skip(matches@.len() as int),
                change_bytes == entry_bytes(matches@), change_bytes <= self.limits.change_bytes,
                change_bytes == scanned_bytes(all.take(matches@.len() as int), false),
                prev_kv ==> response_bytes == change_bytes && response_bytes <= self.limits.response_bytes,
                forall|i: int| 0 <= i < matches@.len() ==> projected_entry(#[trigger] matches@[i], all[i], false),
            decreases scan@.len(),
        {
            let Some((key, stored)) = scan.next() else {
                proof { assert(response_keys(matches@) =~= scan_keys(all)); }
                return Ok((matches, requested));
            };
            if matches.len() == self.limits.scan_entries { return Err(Error::ScanLimit); }
            if matches.len() == self.limits.delete_entries { return Err(Error::DeleteLimit); }
            let len = stored.value.as_slice().len();
            let next_change = charge_entry(change_bytes, key_bytes(key).len(), len, self.limits.change_bytes);
            let ghost index = matches@.len() as int;
            proof { scanned_bytes_step(all, index, false); }
            let Some(next_change) = next_change else {
                proof {
                    assert(scan_is_model(self, span, all));
                    assert(scanned_bytes(all.take(index + 1), false) > self.limits.change_bytes);
                }
                return Err(Error::ChangeLimit);
            };
            change_bytes = next_change;
            if prev_kv {
                let next_response = charge_entry(response_bytes, key_bytes(key).len(), len, self.limits.response_bytes);
                let Some(next_response) = next_response else {
                    proof {
                        assert(scan_is_model(self, span, all));
                        assert(scanned_bytes(all.take(index + 1), false) > self.limits.response_bytes);
                    }
                    return Err(Error::ResponseLimit);
                };
                response_bytes = next_response;
            }
            let ghost before = matches@;
            let entry = stored.entry(key, false);
            proof {
                assert(matches@.len() < all.len());
                assert(matches@.len() < shape.scratch_entries);
                assert(24 * (matches@.len() + 1) <= change_bytes);
                assert(matches@.len() < self.limits.change_bytes / 24);
                assert(matches@.len() < maximum);
            }
            let grown = bounded_entry_push(matches, requested, maximum, entry);
            matches = grown.0;
            requested = grown.1;
            proof {
                assert(matches@.drop_last() =~= before);
                assert(matches@.last() == entry);
                reveal_with_fuel(entry_bytes, 2);
            }
        }
    }

    spec fn delete_error(&self, span: &Span<'_>, prev_kv: bool, error: Error) -> bool {
        if error is CounterExhausted {
            &&& crate::v16_application_model::range_count(self.model(), span.model()) > 0
            &&& (self.revision < 0 || self.revision == i64::MAX)
        } else {
            self.delete_plan_error(span, prev_kv, error)
        }
    }

    fn delete_range(&mut self, span: &Span<'_>, prev_kv: bool) -> (out: Result<Applied, Error>)
        ensures
            final(self).limits == old(self).limits,
            match out {
                Err(error) => final(self).model() == old(self).model()
                    && old(self).delete_error(span, prev_kv, error),
                Ok(applied) => delete_range_success(old(self), final(self), span, prev_kv, applied),
            },
    {
        let mut staging = None;
        self.delete_range_reusing_outputs(span, prev_kv, None, &mut staging, false)
    }

    fn delete_range_reusing_outputs(&mut self, span: &Span<'_>, prev_kv: bool,
        scratch: Option<DeleteScratch>, staging: &mut Option<(Vec<Entry>, usize)>,
        recycle: bool) -> (out: Result<Applied, Error>)
        requires match scratch { Some(storage) => storage.ready(old(self).limits), None => true },
            delete_staging_ready(*old(staging), old(self).limits),
        ensures
            final(self).limits == old(self).limits,
            delete_staging_ready(*final(staging), final(self).limits),
            match out {
                Err(error) => final(self).model() == old(self).model()
                    && old(self).delete_error(span, prev_kv, error),
                Ok(applied) => delete_range_success(old(self), final(self), span, prev_kv, applied),
            },
    {
        let ghost source = self.entries@;
        let ghost before_state = self.model();
        let mut old_storage = None;
        std::mem::swap(staging, &mut old_storage);
        let mut entries = Vec::new();
        let mut requested = 0usize;
        if let Some((reused, size)) = old_storage {
            entries = reused;
            requested = size;
        }
        let (matches, requested) = self.plan_delete(span, prev_kv, entries, requested)?;
        let deleted = matches.len();
        proof { response_keys(matches@).unique_seq_to_set(); }
        let revision = if deleted == 0 { self.revision }
            else { next_counter(self.revision).ok_or(Error::CounterExhausted)? };
        let ghost staged = matches@;
        let ghost keys = response_keys(staged);
        let ghost expected = crate::v16_application_model::delete(before_state, span.model());
        proof {
            let target = crate::v16_application_model::matching(before_state, span.model());
            keys.to_set_ensures();
            if deleted == 0 {
                assert(target =~= Set::<Seq<u8>>::empty());
            } else {
                assert(target.contains(keys[0]));
                assert(!target.is_empty());
            }
            assert(expected.status is Ok);
            assert(revision as int == expected.next.revision);
            assert(keys.to_set() =~= expected.removed.dom());
            assert forall|i: int| 0 <= i < staged.len() implies {
                let entry = #[trigger] staged[i];
                expected.removed.contains_key(entry.key_view())
                    && entry.logical() == expected.removed[entry.key_view()] && entry.value.is_some()
            } by {
                assert(keys[i] == staged[i].key_view());
                assert(keys.to_set().contains(keys[i]));
                assert(expected.removed[keys[i]] == source[keys[i]].logical());
            };
            assert(project(source.remove_keys(keys.to_set())) =~= expected.next.entries);
            assert(delete_plan_ok(source, staged, keys, expected, revision));
        }
        // Same-size, same-projection reuse avoids retaining a larger shape.
        // The preflight still precedes every removal, including all errors.
        let (mut changes, mut previous) = match scratch {
            Some(storage) if storage.deleted == deleted && storage.prev_kv == prev_kv =>
                (storage.changes, storage.previous),
            _ => (Vec::with_capacity(deleted), Vec::with_capacity(if prev_kv { deleted } else { 0 })),
        };
        // Origins move the staged images with no extra reference increments.
        // Non-origins share images while retaining the descriptor allocation.
        let mut reusable = Vec::new();
        let mut pending = if recycle {
            reusable = matches;
            Vec::<Entry>::new().into_iter()
        } else {
            matches.into_iter()
        };
        let mut index = 0;
        while index < deleted
            invariant
                delete_plan_ok(source, staged, keys, expected, revision),
                staged.len() <= self.limits.scan_entries,
                staged.len() <= self.limits.delete_entries,
                entry_bytes(staged) <= self.limits.change_bytes,
                prev_kv ==> entry_bytes(staged) <= self.limits.response_bytes,
                self.revision as int == before_state.revision,
                self.limits == old(self).limits,
                deleted == staged.len(), index <= deleted,
                recycle ==> reusable@ == staged,
                !recycle ==> vstd::std_specs::iter::IteratorSpec::remaining(&pending) == staged.skip(index as int),
                requested <= self.limits.scan_entries,
                requested <= self.limits.delete_entries,
                requested <= self.limits.change_bytes / 24,
                self.entries@ == source.remove_keys(keys.take(index as int).to_set()),
                changes@.len() == index,
                previous@.len() == if prev_kv { index as nat } else { 0nat },
                forall|i: int| 0 <= i < index ==> {
                    let c = #[trigger] changes@[i];
                    &&& c.after.is_none() && c.ordinal as int == i && c.revision == revision
                    &&& match c.before {
                        Some(entry) => entry.key_view() == staged[i].key_view()
                            && entry.logical() == staged[i].logical() && entry.value.is_some(),
                        None => false,
                    }
                },
                forall|i: int| 0 <= i < previous@.len() ==> {
                    let e = #[trigger] previous@[i];
                    e.key_view() == keys[i] && e.logical() == staged[i].logical() && e.value.is_some()
                },
            decreases deleted - index,
        {
            let before = if recycle { reusable[index].share() } else { pending.next().unwrap() };
            if prev_kv { previous.push(before.share()); }
            self.entries.remove(key_bytes(&before.key));
            changes.push(Change { revision, ordinal: index, before: Some(before), after: None });
            proof {
                assert(keys.take(index as int + 1) =~= keys.take(index as int).push(keys[index as int]));
                keys.take(index as int).lemma_push_to_set_commute(keys[index as int]);
                assert(self.entries@ =~= source.remove_keys(keys.take(index as int + 1).to_set()));
            }
            index += 1;
        }
        self.revision = revision;
        proof {
            assert(keys.take(deleted as int) =~= keys);
            assert(project(self.entries@) =~= expected.next.entries);
            let removed = changes@.map_values(|c: Change| match c.before {
                Some(entry) => entry.key_view(), None => Seq::empty(),
            });
            assert(removed =~= keys);
            let images = deletion_images(changes@);
            assert forall|i: int| 0 <= i < images.len() implies
                image_bytes(#[trigger] images[i]) == image_bytes(#[trigger] staged[i]) by {
                assert(images[i] == changes@[i].before->0);
            };
            equal_entry_charges(images, staged);
            if prev_kv {
                assert forall|i: int| 0 <= i < previous@.len() implies
                    image_bytes(#[trigger] previous@[i]) == image_bytes(#[trigger] staged[i]) by {
                    assert(keys[i] == staged[i].key_view());
                };
                equal_entry_charges(previous@, staged);
            }
        }
        if recycle && deleted != 0 {
            reusable.clear();
            *staging = Some((reusable, requested));
        }
        Ok(Applied { revision, response: Response::DeleteRange { deleted, previous }, changes })
    }

    // Single verified preflight shared by full and compact Put. Borrow
    // the previous image and create only the new authoritative Stored.
    // No change/response object is required until the caller selects it.
    fn prepare_put<'a>(&'a self, key: &[u8], value: PutInput<'_>, prev_kv: bool)
        -> (out: Result<PreparedPut<'a>, Error>)
        ensures match out {
            Err(error) => put_error(self.model(), self.limits, key@, value.view(), prev_kv) == Some(error),
            Ok(PreparedPut { previous, stored }) => {
                let expected = crate::v16_application_model::put(self.model(), key@, value.view());
                &&& expected.status is Ok
                &&& put_error(self.model(), self.limits, key@, value.view(), prev_kv).is_none()
                &&& stored.logical() == expected.next.entries[key@]
                &&& stored.mod_revision as int == expected.next.revision
                &&& project(self.entries@.insert(key@, stored)) == expected.next.entries
                &&& match previous {
                    Some((owned, old)) => crate::v16_index::key_view(owned) == key@
                        && self.entries@.contains_key(key@) && *old == self.entries@[key@]
                        && expected.previous == Some(old.logical()),
                    None => !self.entries@.contains_key(key@) && expected.previous.is_none(),
                }
            },
        },
    {
        if key.is_empty() {
            return Err(Error::EmptyKey);
        }
        let revision = next_counter(self.revision).ok_or(Error::CounterExhausted)?;
        let old = self.entries.get(key);
        let mut change_bytes = 0;
        let (create_revision, version) = if let Some((_, stored)) = old {
            let len = stored.value.as_slice().len();
            change_bytes = charge_entry(0, key.len(), len, self.limits.change_bytes)
                .ok_or(Error::ChangeLimit)?;
            if prev_kv {
                charge_entry(0, key.len(), len, self.limits.response_bytes)
                    .ok_or(Error::ResponseLimit)?;
            }
            (
                stored.create_revision,
                next_counter(stored.version).ok_or(Error::CounterExhausted)?,
            )
        } else {
            (revision, 1)
        };
        charge_entry(
            change_bytes,
            key.len(),
            value.as_slice().len(),
            self.limits.change_bytes,
        )
        .ok_or(Error::ChangeLimit)?;
        let stored = Stored {
            value: value.into_owned(),
            create_revision,
            mod_revision: revision,
            version,
        };
        proof {
            let expected = crate::v16_application_model::put(self.model(), key@, value.view());
            assert(expected.status is Ok);
            assert(project(self.entries@.insert(key@, stored)) =~= expected.next.entries);
        }
        Ok(PreparedPut { previous: old, stored })
    }

    fn commit_prepared_put(&mut self, owned_key: Arc<[u8]>, stored: Stored)
        ensures final(self).limits == old(self).limits,
            final(self).entries@ == old(self).entries@.insert(crate::v16_index::key_view(&owned_key), stored),
            final(self).revision == stored.mod_revision,
    {
        let revision = stored.mod_revision;
        self.entries.insert(owned_key, stored);
        self.revision = revision;
    }

    fn put_point(&mut self, key: &[u8], value: &SharedPayload, prev_kv: bool, keep_value: bool)
        -> (out: Result<PointResult, Error>)
        ensures final(self).policy() == old(self).policy(),
            final(self).model() == put_point_model(old(self), key@, value.view(), prev_kv),
            compact_view(out) == put_point_view(old(self), key@, value.view(), prev_kv, keep_value),
    {
        self.put_point_input(key, PutInput::Borrowed(value), prev_kv, keep_value)
    }

    fn put_point_input(&mut self, key: &[u8], value: PutInput<'_>, prev_kv: bool, keep_value: bool)
        -> (out: Result<PointResult, Error>)
        ensures final(self).policy() == old(self).policy(),
            final(self).model() == put_point_model(old(self), key@, value.view(), prev_kv),
            compact_view(out) == put_point_view(old(self), key@, value.view(), prev_kv, keep_value),
    {
        let point_plan = self.prepare_put(key, value, prev_kv)?;
        let previous = point_plan.previous;
        let stored = point_plan.stored;
        let (owned_key, response_value, entry_count) = match previous {
            Some((owned, old)) => {
                let previous_value = if keep_value && prev_kv { Some(old.value.share_point()) } else { None };
                (share_key(owned), previous_value, if prev_kv { 1usize } else { 0usize })
            },
            None => (own_key(key), None, 0usize),
        };
        self.commit_prepared_put(owned_key, stored);
        Ok(PointResult { value: response_value, change_count: 1, entry_count })
    }

    #[allow(clippy::manual_map)] // The verified clone is borrowed from the pre-mutation image.
    fn put(&mut self, key: &[u8], value: &SharedPayload, prev_kv: bool) -> (out: Result<Applied, Error>)
        ensures
            final(self).limits == old(self).limits,
            match out {
                Err(error) => final(self).model() == old(self).model()
                    && put_error(old(self).model(), old(self).limits, key@, value.view(), prev_kv) == Some(error),
                Ok(applied) => put_success(old(self), final(self), key@, value.view(), prev_kv, applied),
            },
    {
        self.put_reusing_changes(key, value, prev_kv, Vec::new(), false)
    }

    #[allow(clippy::manual_map)]
    fn put_reusing_changes(&mut self, key: &[u8], value: &SharedPayload, prev_kv: bool,
        mut changes: Vec<Change>, recycle: bool) -> (out: Result<Applied, Error>)
        requires changes@.len() == 0,
        ensures
            final(self).limits == old(self).limits,
            match out {
                Err(error) => final(self).model() == old(self).model()
                    && put_error(old(self).model(), old(self).limits, key@, value.view(), prev_kv) == Some(error),
                Ok(applied) => put_success(old(self), final(self), key@, value.view(), prev_kv, applied),
            },
    {
        let ghost before_state = self.model();
        let ghost before_entries = self.entries@;
        let plan = self.prepare_put(key, PutInput::Borrowed(value), prev_kv)?;
        let old = plan.previous;
        let stored = plan.stored;
        let revision = stored.mod_revision;
        let (owned_key, before) = match old {
            Some((key, stored)) => (share_key(key), Some(stored.entry(key, false))),
            None => (own_key(key), None),
        };
        let after = stored.entry(&owned_key, false);
        let previous = if prev_kv { match &before { Some(entry) => Some(entry.share()), None => None } } else { None };
        let change = Change {
            revision,
            ordinal: 0,
            before,
            after: Some(after),
        };
        let changes = if recycle {
            changes.push(change);
            changes
        } else {
            vec![change]
        };
        let ghost inserted = stored;
        self.commit_prepared_put(owned_key, stored);
        proof {
            let expected = crate::v16_application_model::put(before_state, key@, value.view());
            assert(expected.status is Ok);
            assert(project(before_entries.insert(key@, inserted)) =~= expected.next.entries);
        }
        Ok(Applied {
            revision,
            response: Response::Put { previous },
            changes,
        })
    }

}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PeerId;
    use crate::kv::RequestId;

    const LIMITS: Limits = Limits {
        scan_entries: 16,
        delete_entries: 16,
        response_bytes: 4096,
        change_bytes: 4096,
    };

    // Equality of logical outcomes, not representation tags. The original
    // full-witness compact path still retains exact heap-owner equality.
    fn logical_point(
        result: &Result<PointResult, Error>,
    ) -> Result<(Option<&[u8]>, usize, usize), Error> {
        result
            .as_ref()
            .map(|r| {
                (
                    r.value.as_ref().map(PointValue::as_slice),
                    r.change_count,
                    r.entry_count,
                )
            })
            .map_err(|error| *error)
    }

    fn assert_logical_installed(actual: &PointInstalled, expected: &PointInstalled) {
        match (actual, expected) {
            (
                PointInstalled::Applied {
                    batch: a,
                    results: ar,
                },
                PointInstalled::Applied {
                    batch: b,
                    results: br,
                },
            ) => {
                assert_eq!(a, b);
                assert_eq!(ar.len(), br.len());
                for (a, b) in ar.iter().zip(br) {
                    assert_eq!(logical_point(a), logical_point(b));
                }
            }
            _ => assert_eq!(actual, expected),
        }
    }

    fn batch(sequence: u64, incarnation: u64) -> BatchId {
        BatchId::new(
            PeerId(0),
            RequestId {
                client: incarnation,
                sequence: 0,
            },
            sequence,
        )
    }

    #[test]
    fn incremental_origin_cursor_matches_full_ordered_results() {
        let value = SharedPayload::from_vec(vec![4; 16], 16).unwrap();
        let operations = [
            Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: true,
            },
            Operation::Range {
                span: Span::From(b"a"),
                limit: 0,
                keys_only: false,
                count_only: false,
            },
            Operation::DeleteRange {
                span: Span::Exact(b"a"),
                prev_kv: true,
            },
        ];
        let id = batch(1, 1);
        let mut baseline = CanonicalOrder::new(LIMITS, 8, 32, MAX_BATCH);
        let Installed::Applied { results, .. } = baseline.install_full(0, id, &operations).unwrap()
        else {
            panic!("expected installed batch");
        };
        let candidate = CanonicalOrder::new(LIMITS, 8, 32, MAX_BATCH);
        let OriginStart::Ready(mut cursor) = candidate.begin_origin(0, id, &operations) else {
            panic!("expected fresh cursor");
        };
        for (offset, expected) in results.into_iter().enumerate() {
            assert_eq!(cursor.next_result(), Some((offset, expected)));
        }
        assert_eq!(cursor.next_result(), None);
        let owner = cursor.finish().unwrap();
        assert_eq!(owner.revision(), baseline.revision());
        assert_eq!(owner.next_slot(), baseline.next_slot());
        let OriginStart::Replay(owner) = owner.begin_origin(1, id, &operations) else {
            panic!("expected replay");
        };
        assert_eq!(owner.revision(), baseline.revision());
        assert_eq!(owner.next_slot(), 2);

        let candidate = CanonicalOrder::new(LIMITS, 8, 32, MAX_BATCH);
        let OriginStart::Ready(mut incomplete) = candidate.begin_origin(0, id, &operations) else {
            panic!("expected fresh cursor");
        };
        assert!(incomplete.next_result().is_some());
        assert!(incomplete.finish().is_none());
    }

    #[test]
    fn bounded_entry_growth_tracks_requested_capacity() {
        let value = SharedPayload::from_vec(vec![5; 16], 16).unwrap();
        let entry = Entry {
            key: Arc::from(&b"k"[..]),
            value: Some(value),
            create_revision: 2,
            mod_revision: 2,
            version: 1,
        };
        for maximum in [1, 2, 3, 4, 5, 7, 8, 9, 16, 127, 128] {
            let mut entries = Vec::new();
            let mut requested = 0;
            for i in 0..maximum {
                let previous = requested;
                (entries, requested) =
                    bounded_entry_push(entries, requested, maximum, entry.clone());
                assert_eq!(entries.len(), i + 1);
                assert!(entries.len() <= requested && requested <= maximum);
                assert_eq!(entries.capacity(), requested);
                if i < previous {
                    assert_eq!(requested, previous);
                }
            }
            assert_eq!(requested, maximum);
            assert!(entries.iter().all(|e| e == &entry));
        }
    }

    #[test]
    fn canonical_non_origin_reuses_delete_outputs_without_retaining_values() {
        let mut owner = CanonicalOrder::new(LIMITS, 8, 32, MAX_BATCH);
        let delete = [Operation::DeleteRange {
            span: Span::From(b"a"),
            prev_kv: true,
        }];
        let mut addresses = None;
        for cycle in 0..2u64 {
            let value = SharedPayload::from_vec(vec![cycle as u8; 16], 16).unwrap();
            let weak = value.weak();
            let puts = [
                Operation::Put {
                    key: b"a",
                    value: &value,
                    prev_kv: false,
                },
                Operation::Put {
                    key: b"b",
                    value: &value,
                    prev_kv: false,
                },
            ];
            owner
                .install_discard(cycle * 2, Some(batch(cycle * 2 + 1, 1)), &puts)
                .unwrap();
            drop(value);
            owner
                .install_discard(cycle * 2 + 1, Some(batch(cycle * 2 + 2, 1)), &delete)
                .unwrap();
            let scratch = owner.scratch.delete.as_ref().unwrap();
            assert!(scratch.changes.is_empty());
            assert!(scratch.previous.is_empty());
            assert_eq!(scratch.deleted, 2);
            assert_eq!(weak.strong_count(), 0);
            let (staging, requested) = owner.scratch.delete_staging.as_ref().unwrap();
            assert!(staging.is_empty());
            assert_eq!(*requested, 2);
            let actual = (
                scratch.changes.as_ptr(),
                scratch.previous.as_ptr(),
                staging.as_ptr(),
            );
            if let Some(expected) = addresses {
                assert_eq!(actual, expected);
            }
            addresses = Some(actual);
        }
        owner
            .install_discard(4, Some(batch(5, 1)), &delete)
            .unwrap();
        let scratch = owner.scratch.delete.as_ref().unwrap();
        assert_eq!(scratch.deleted, 0);
        assert_eq!(scratch.changes.capacity(), 0);
        assert_eq!(scratch.previous.capacity(), 0);
        assert!(owner.scratch.delete_staging.is_none());
        assert_eq!(owner.revision(), 7);
    }

    #[test]
    fn delete_staging_error_retires_scratch_without_mutating_keyspace() {
        let limits = Limits {
            delete_entries: 1,
            ..LIMITS
        };
        let mut owner = CanonicalOrder::new(limits, 8, 32, MAX_BATCH);
        let value = SharedPayload::from_vec(vec![6; 16], 16).unwrap();
        let weak = value.weak();
        let put = |key| Operation::Put {
            key,
            value: &value,
            prev_kv: false,
        };
        let broad = [Operation::DeleteRange {
            span: Span::From(b"a"),
            prev_kv: true,
        }];
        owner
            .install_discard(0, Some(batch(1, 1)), &[put(b"a")])
            .unwrap();
        owner.install_discard(1, Some(batch(2, 1)), &broad).unwrap();
        assert!(owner.scratch.delete_staging.is_some());
        owner
            .install_discard(2, Some(batch(3, 1)), &[put(b"a"), put(b"b")])
            .unwrap();
        let revision = owner.revision();
        // The second staged match triggers DeleteLimit before any removal.
        owner.install_discard(3, Some(batch(4, 1)), &broad).unwrap();
        assert_eq!(owner.revision(), revision);
        assert!(owner.scratch.delete_staging.is_none());
        assert!(owner.scratch.delete.is_none());
        let query = [Operation::Range {
            span: Span::From(b"a"),
            limit: 0,
            keys_only: false,
            count_only: false,
        }];
        let Installed::Applied { results, .. } =
            owner.install_full(4, batch(5, 1), &query).unwrap()
        else {
            panic!("expected origin read after deterministic deletion error");
        };
        let Response::Range { entries, count, .. } = &results[0].as_ref().unwrap().response else {
            panic!("expected Range response");
        };
        assert_eq!(*count, 2);
        assert_eq!(entries.len(), 2);
        drop(results);
        owner
            .install_discard(
                5,
                Some(batch(6, 1)),
                &[Operation::DeleteRange {
                    span: Span::Exact(b"a"),
                    prev_kv: false,
                }],
            )
            .unwrap();
        drop(value);
        owner.install_discard(6, Some(batch(7, 1)), &broad).unwrap();
        assert_eq!(weak.strong_count(), 0);
        assert!(owner.scratch.delete_staging.is_some());
        assert_eq!(owner.revision(), revision + 2);
    }

    #[test]
    fn canonical_non_origin_reuses_put_descriptor_across_slots() {
        let mut owner = CanonicalOrder::new(LIMITS, 8, 32, MAX_BATCH);
        let value = SharedPayload::from_vec(vec![3; 8], 8).unwrap();
        let put = [Operation::Put {
            key: b"a",
            value: &value,
            prev_kv: true,
        }];
        let count = [Operation::Range {
            span: Span::From(b"a"),
            limit: 0,
            keys_only: false,
            count_only: true,
        }];
        assert!(owner.scratch.changes.is_none());
        owner.install_discard(0, Some(batch(1, 1)), &put).unwrap();
        let storage = owner.scratch.changes.as_ref().unwrap();
        assert!(storage.is_empty());
        assert_eq!(storage.capacity(), 1);
        let address = storage.as_ptr();
        owner.install_discard(1, Some(batch(2, 1)), &count).unwrap();
        owner.install_discard(2, Some(batch(3, 1)), &put).unwrap();
        owner.install_discard(3, Some(batch(3, 1)), &put).unwrap();
        let storage = owner.scratch.changes.as_ref().unwrap();
        assert!(storage.is_empty());
        assert_eq!(storage.as_ptr(), address);
        assert_eq!(owner.revision(), 3);
        assert_eq!(owner.next_slot(), 4);
    }

    #[test]
    fn canonical_non_origin_reuses_broad_range_without_retaining_images() {
        let mut owner = CanonicalOrder::new(LIMITS, 8, 32, MAX_BATCH);
        let value = SharedPayload::from_vec(vec![7; 16], 16).unwrap();
        let weak = value.weak();
        let puts = [
            Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: false,
            },
            Operation::Put {
                key: b"b",
                value: &value,
                prev_kv: false,
            },
            Operation::Put {
                key: b"c",
                value: &value,
                prev_kv: false,
            },
        ];
        owner.install_discard(0, Some(batch(1, 1)), &puts).unwrap();
        let broad = [Operation::Range {
            span: Span::From(b"a"),
            limit: 0,
            keys_only: false,
            count_only: false,
        }];
        owner.install_discard(1, Some(batch(2, 1)), &broad).unwrap();
        let (storage, requested) = owner.scratch.range.as_ref().unwrap();
        assert!(storage.is_empty());
        assert_eq!(*requested, 4);
        assert_eq!(storage.capacity(), *requested);
        let address = storage.as_ptr();
        owner.install_discard(2, Some(batch(3, 1)), &broad).unwrap();
        let count = [Operation::Range {
            span: Span::From(b"a"),
            limit: 0,
            keys_only: false,
            count_only: true,
        }];
        owner.install_discard(3, Some(batch(4, 1)), &count).unwrap();
        let (storage, requested) = owner.scratch.range.as_ref().unwrap();
        assert!(storage.is_empty());
        assert_eq!(storage.as_ptr(), address);
        assert_eq!(*requested, 4);

        let limited = [Operation::Range {
            span: Span::From(b"a"),
            limit: 1,
            keys_only: true,
            count_only: false,
        }];
        owner
            .install_discard(4, Some(batch(5, 1)), &limited)
            .unwrap();
        let (storage, requested) = owner.scratch.range.as_ref().unwrap();
        assert!(storage.is_empty());
        assert_eq!(*requested, 1);
        assert_eq!(storage.capacity(), 1);
        let delete = [Operation::DeleteRange {
            span: Span::From(b"a"),
            prev_kv: false,
        }];
        drop(value);
        owner
            .install_discard(5, Some(batch(6, 1)), &delete)
            .unwrap();
        assert_eq!(weak.strong_count(), 0);
        assert_eq!(owner.revision(), 5);
        assert_eq!(owner.next_slot(), 6);
    }

    #[test]
    fn canonical_order_checks_actual_put_fields_before_consuming_slot() {
        let mut owner = CanonicalOrder::new(LIMITS, 1, 8, MAX_BATCH);
        let value = SharedPayload::from_vec(vec![7; 9], 9).unwrap();
        let small = SharedPayload::from_vec(vec![7; 8], 8).unwrap();
        let id = batch(1, 1);
        for (key, payload) in [(&b"ab"[..], &small), (&b"a"[..], &value)] {
            let ops = [Operation::Put {
                key,
                value: payload,
                prev_kv: false,
            }];
            assert_eq!(
                owner.install_discard(0, Some(id), &ops),
                Err(CanonicalInstallError::InputBounds)
            );
            assert_eq!(owner.next_slot(), 0);
            assert_eq!(owner.revision(), 1);
        }
        let ops = [Operation::Put {
            key: b"a",
            value: &small,
            prev_kv: false,
        }];
        assert_eq!(
            owner.install_discard(0, Some(id), &ops),
            Ok(Discarded::Applied(id))
        );
        assert_eq!(owner.revision(), 2);
        assert_eq!(
            owner.install_discard(1, Some(id), &ops),
            Ok(Discarded::Replay)
        );
        assert_eq!(owner.revision(), 2);
        assert_eq!(owner.next_slot(), 2);
    }

    #[test]
    fn discarded_install_matches_full_state_and_replay() {
        let limits = Limits {
            delete_entries: 1,
            ..LIMITS
        };
        let mut full = OrderedApplication::new(limits);
        let mut discarded = OrderedApplication::new(limits);
        let value = SharedPayload::from_vec(vec![9; 16], 16).unwrap();
        let id = batch(1, 1);
        let ops = [
            Operation::Put {
                key: b"a",
                value: &value,
                prev_kv: true,
            },
            Operation::Put {
                key: b"b",
                value: &value,
                prev_kv: false,
            },
            Operation::DeleteRange {
                span: Span::From(b"a"),
                prev_kv: true,
            },
            Operation::Range {
                span: Span::From(b"a"),
                limit: 1,
                keys_only: true,
                count_only: false,
            },
            Operation::DeleteRange {
                span: Span::Exact(b"a"),
                prev_kv: false,
            },
        ];
        assert_eq!(
            discarded.install_discard_slot(1, Some(id), &ops, MAX_BATCH),
            Err(InstallError::Slot(SlotError::OutOfOrder))
        );
        assert_eq!(
            discarded.install_discard_slot(0, Some(id), &ops, 1),
            Err(InstallError::BatchTooLarge)
        );
        assert_eq!(
            discarded.install_discard_slot(0, None, &ops, MAX_BATCH),
            Err(InstallError::Slot(SlotError::BatchKind))
        );
        assert_eq!(full.install(Slot(0), None, &[]), Ok(Installed::Empty));
        assert_eq!(
            discarded.install_discard_slot(0, None, &[], MAX_BATCH),
            Ok(Discarded::Empty)
        );
        let Installed::Applied { results, .. } = full.install(Slot(1), Some(id), &ops).unwrap()
        else {
            panic!("expected full outcomes");
        };
        assert_eq!(results[2], Err(Error::DeleteLimit));
        assert_eq!(
            discarded.install_discard_slot(1, Some(id), &ops, MAX_BATCH),
            Ok(Discarded::Applied(id))
        );
        assert_eq!(full.install(Slot(2), Some(id), &ops), Ok(Installed::Replay));
        assert_eq!(
            discarded.install_discard_slot(2, Some(id), &ops, MAX_BATCH),
            Ok(Discarded::Replay)
        );
        let read = [Operation::Range {
            span: Span::From(b"a"),
            limit: 0,
            keys_only: false,
            count_only: false,
        }];
        let read_id = batch(2, 1);
        assert_eq!(
            full.install(Slot(3), Some(read_id), &read),
            discarded.install(Slot(3), Some(read_id), &read)
        );
        assert_eq!(full.revision(), discarded.revision());
        assert_eq!(full.next_slot(), discarded.next_slot());
    }

    #[test]
    fn ordered_install_preserves_positions_and_suppresses_replays() {
        let mut app = OrderedApplication::new(Limits {
            delete_entries: 1,
            ..LIMITS
        });
        let value = SharedPayload::from_vec(vec![9], 1).unwrap();
        let id = batch(1, 1);
        let operations = || {
            [
                Operation::Put {
                    key: b"a",
                    value: &value,
                    prev_kv: true,
                },
                Operation::Put {
                    key: b"b",
                    value: &value,
                    prev_kv: true,
                },
                Operation::DeleteRange {
                    span: Span::From(b"a"),
                    prev_kv: true,
                },
                Operation::Range {
                    span: Span::From(b"a"),
                    limit: 1,
                    keys_only: true,
                    count_only: false,
                },
            ]
        };
        assert_eq!(app.install(Slot(0), None, &[]), Ok(Installed::Empty));
        let Installed::Applied {
            batch: applied,
            results,
        } = app.install(Slot(1), Some(id), &operations()).unwrap()
        else {
            panic!("expected a first application");
        };
        assert_eq!(applied, id);
        assert_eq!(results.len(), 4);
        assert_eq!(results[0].as_ref().unwrap().revision, 2);
        assert_eq!(results[1].as_ref().unwrap().revision, 3);
        assert_eq!(results[2], Err(Error::DeleteLimit));
        let read = results[3].as_ref().unwrap();
        assert_eq!(read.revision, 3);
        let Response::Range {
            entries,
            count,
            more,
        } = &read.response
        else {
            panic!()
        };
        assert_eq!(
            (*count, *more, entries[0].key.as_ref()),
            (2, true, b"a".as_slice())
        );
        assert_eq!(
            app.install(Slot(2), Some(id), &operations()),
            Ok(Installed::Replay)
        );
        assert_eq!(app.revision(), 3);
        let put = Operation::Put {
            key: b"a",
            value: &value,
            prev_kv: false,
        };
        assert!(matches!(
            app.install(Slot(3), Some(batch(1, 2)), &[put]),
            Ok(Installed::Applied { .. })
        ));
        assert_eq!(app.revision(), 4);
        assert_eq!(app.next_slot(), Slot(4));
    }

    // Compare the compact installer to the original public full-result
    // installer, independently inspecting the original response and state.
    #[test]
    fn compact_installer_matches_full_results_and_metadata() {
        let empty = SharedPayload::from_vec(vec![], 0).unwrap();
        let value = SharedPayload::from_vec(vec![0, 255, 9], 3).unwrap();
        for keep in [false, true] {
            let mut full = OrderedApplication::new(LIMITS);
            let mut compact = OrderedApplication::new(LIMITS);
            let mut fast = OrderedApplication::new(LIMITS);
            let operations = || {
                [
                    Operation::Put {
                        key: b"a",
                        value: &empty,
                        prev_kv: true,
                    },
                    Operation::Put {
                        key: b"a",
                        value: &value,
                        prev_kv: true,
                    },
                    Operation::Put {
                        key: b"b",
                        value: &empty,
                        prev_kv: false,
                    },
                    Operation::Range {
                        span: Span::Exact(b"a"),
                        limit: 1,
                        keys_only: false,
                        count_only: false,
                    },
                    Operation::Range {
                        span: Span::From(b"a"),
                        limit: 0,
                        keys_only: false,
                        count_only: false,
                    },
                    Operation::Range {
                        span: Span::Exact(b"a"),
                        limit: 1,
                        keys_only: true,
                        count_only: false,
                    },
                    Operation::Range {
                        span: Span::Exact(b"a"),
                        limit: 0,
                        keys_only: false,
                        count_only: true,
                    },
                    Operation::Range {
                        span: Span::Exact(b"missing"),
                        limit: 1,
                        keys_only: false,
                        count_only: false,
                    },
                    Operation::Put {
                        key: b"",
                        value: &empty,
                        prev_kv: true,
                    },
                    Operation::DeleteRange {
                        span: Span::From(b"a"),
                        prev_kv: true,
                    },
                    Operation::DeleteRange {
                        span: Span::Exact(b"missing"),
                        prev_kv: true,
                    },
                    Operation::Put {
                        key: b"c",
                        value: &value,
                        prev_kv: false,
                    },
                ]
            };
            assert_eq!(
                compact.install_point_slot(1, Some(batch(1, 1)), &operations(), MAX_BATCH, keep),
                Err(InstallError::Slot(SlotError::OutOfOrder))
            );
            assert_eq!(
                compact.install_point_slot(0, Some(batch(1, 1)), &[], MAX_BATCH, keep),
                Err(InstallError::Slot(SlotError::BatchKind))
            );
            assert_eq!(
                compact.install_point_slot(0, Some(batch(1, 1)), &operations(), 1, keep),
                Err(InstallError::BatchTooLarge)
            );
            assert_eq!(
                fast.install_fast_point_slot(1, Some(batch(1, 1)), &operations(), MAX_BATCH, keep),
                Err(InstallError::Slot(SlotError::OutOfOrder))
            );
            assert_eq!(
                fast.install_fast_point_slot(0, Some(batch(1, 1)), &[], MAX_BATCH, keep),
                Err(InstallError::Slot(SlotError::BatchKind))
            );
            assert_eq!(
                fast.install_fast_point_slot(0, Some(batch(1, 1)), &operations(), 1, keep),
                Err(InstallError::BatchTooLarge)
            );
            for sequence in 0..32u64 {
                let slot = sequence * 3;
                let id = batch(sequence / 2, 1 + sequence % 2);
                let ops = operations();
                let Installed::Applied {
                    batch: a,
                    results: expected,
                } = full.install(Slot(slot), Some(id), &ops).unwrap()
                else {
                    panic!()
                };
                let PointInstalled::Applied {
                    batch: b,
                    results: actual,
                } = compact
                    .install_point_slot(slot, Some(id), &ops, MAX_BATCH, keep)
                    .unwrap()
                else {
                    panic!()
                };
                assert_eq!(a, b);
                let PointInstalled::Applied {
                    batch: c,
                    results: specialized,
                } = fast
                    .install_fast_point_slot(slot, Some(id), &ops, MAX_BATCH, keep)
                    .unwrap()
                else {
                    panic!()
                };
                assert_eq!(a, c);
                assert_eq!(actual, specialized);
                assert_eq!(actual.len(), expected.len());
                for (expected, actual) in expected.into_iter().zip(actual) {
                    match (expected, actual) {
                        (Err(a), Err(b)) => assert_eq!(a, b),
                        (Ok(a), Ok(b)) => {
                            let (count, first) = match a.response {
                                Response::Range { entries, .. } => {
                                    (entries.len(), entries.into_iter().next())
                                }
                                Response::Put { previous } => {
                                    (usize::from(previous.is_some()), previous)
                                }
                                Response::DeleteRange { previous, .. } => {
                                    (previous.len(), previous.into_iter().next())
                                }
                            };
                            assert_eq!(b.entry_count, count);
                            assert_eq!(b.change_count, a.changes.len());
                            assert_eq!(
                                b.value,
                                if keep {
                                    first.and_then(|entry| entry.value).map(PointValue::Heap)
                                } else {
                                    None
                                }
                            );
                        }
                        _ => panic!("changed operation status"),
                    }
                }
                assert_eq!(snapshot(&full.application), snapshot(&compact.application));
                assert_eq!(
                    full.install(Slot(slot + 1), Some(id), &ops),
                    Ok(Installed::Replay)
                );
                assert_eq!(
                    compact.install_point_slot(slot + 1, Some(id), &ops, MAX_BATCH, keep),
                    Ok(PointInstalled::Replay)
                );
                assert_eq!(
                    full.install(Slot(slot + 2), None, &[]),
                    Ok(Installed::Empty)
                );
                assert_eq!(
                    compact.install_point_slot(slot + 2, None, &[], MAX_BATCH, keep),
                    Ok(PointInstalled::Empty)
                );
                assert_eq!(
                    fast.install_fast_point_slot(slot + 1, Some(id), &ops, MAX_BATCH, keep),
                    Ok(PointInstalled::Replay)
                );
                assert_eq!(
                    fast.install_fast_point_slot(slot + 2, None, &[], MAX_BATCH, keep),
                    Ok(PointInstalled::Empty)
                );
                assert_eq!(full.next_slot(), compact.next_slot());
                assert_eq!(full.next_slot(), fast.next_slot());
                assert_eq!(snapshot(&full.application), snapshot(&compact.application));
                assert_eq!(snapshot(&full.application), snapshot(&fast.application));
            }
        }
    }

    #[test]
    fn compact_put_matches_full_at_limits_and_counter_exhaustion() {
        for response_bytes in [0, 25, 26, 28, 4096] {
            for change_bytes in [0, 25, 26, 28, 50, 51, 52, 4096] {
                for keep_value in [false, true] {
                    for prev_kv in [false, true] {
                        for exhausted in [0, 1, 2] {
                            let limits = Limits {
                                response_bytes,
                                change_bytes,
                                ..LIMITS
                            };
                            let mut full = Application::new(LIMITS);
                            let mut direct = Application::new(LIMITS);
                            let mut inline = Application::new(LIMITS);
                            for app in [&mut full, &mut direct, &mut inline] {
                                put(app, b"k", &[], false).unwrap();
                                app.limits = limits;
                                if exhausted == 1 {
                                    app.revision = i64::MAX;
                                } else if exhausted == 2 {
                                    app.entries.get_mut(b"k").unwrap().version = i64::MAX;
                                }
                            }
                            let value = SharedPayload::from_vec(vec![0, 255, 1], 3).unwrap();
                            for key in [&[][..], b"k".as_slice(), b"z".as_slice()] {
                                let expected =
                                    compact_point(full.put(key, &value, prev_kv), keep_value).0;
                                let actual = direct.put_point(key, &value, prev_kv, keep_value);
                                assert_eq!(actual, expected);
                                let projected = inline.put_point_input(
                                    key,
                                    PutInput::Inline(InlineValue::new(value.as_slice())),
                                    prev_kv,
                                    keep_value,
                                );
                                assert_eq!(logical_point(&projected), logical_point(&expected));
                                assert_eq!(snapshot(&full), snapshot(&direct));
                                assert_eq!(snapshot(&full), snapshot(&inline));
                            }
                        }
                    }
                }
            }
        }
    }

    // Test the consuming executable against the original full/compact
    // contract, not just another consuming execution. The two key forms
    // deliberately alias the same bytes; exercise empty and large values,
    // error positions, replays, and both reply ownership modes.
    #[test]
    fn owned_points_match_borrowed_histories_and_clear_only_executed_cells() {
        let body = [0, 255, 0, 0, 0, 7, 9, 0];
        let key = &body[2..6];
        let empty = SharedPayload::from_vec(vec![], 0).unwrap();
        let large = SharedPayload::from_vec(vec![255; 4096], 4096).unwrap();
        let malformed = &body[0..0];
        let make = || {
            vec![
                Some(OwnedPoint {
                    key: PointKey::Binary { start: 2, end: 6 },
                    action: PointAction::put_bytes(empty.as_slice(), 4096).unwrap(),
                }),
                Some(OwnedPoint {
                    key: PointKey::Scalar([0, 0, 0, 7]),
                    action: PointAction::Get,
                }),
                Some(OwnedPoint {
                    key: PointKey::Binary { start: 0, end: 0 },
                    action: PointAction::Put(large.share()),
                }),
                Some(OwnedPoint {
                    key: PointKey::Scalar([0, 0, 0, 7]),
                    action: PointAction::Put(large.share()),
                }),
                Some(OwnedPoint {
                    key: PointKey::Binary { start: 2, end: 6 },
                    action: PointAction::Get,
                }),
                Some(OwnedPoint {
                    key: PointKey::Scalar([0, 0, 0, 7]),
                    action: PointAction::Delete,
                }),
                Some(OwnedPoint {
                    key: PointKey::Binary { start: 2, end: 6 },
                    action: PointAction::Get,
                }),
            ]
        };
        let ops = [
            Operation::Put {
                key,
                value: &empty,
                prev_kv: true,
            },
            Operation::Range {
                span: Span::Exact(key),
                limit: 1,
                keys_only: false,
                count_only: false,
            },
            Operation::Put {
                key: malformed,
                value: &large,
                prev_kv: true,
            },
            Operation::Put {
                key,
                value: &large,
                prev_kv: true,
            },
            Operation::Range {
                span: Span::Exact(key),
                limit: 1,
                keys_only: false,
                count_only: false,
            },
            Operation::DeleteRange {
                span: Span::Exact(key),
                prev_kv: true,
            },
            Operation::Range {
                span: Span::Exact(key),
                limit: 1,
                keys_only: false,
                count_only: false,
            },
        ];
        for keep in [false, true] {
            for limits in [
                Limits {
                    scan_entries: 1,
                    delete_entries: 1,
                    response_bytes: 8192,
                    change_bytes: 16384,
                },
                Limits {
                    scan_entries: 0,
                    delete_entries: 0,
                    response_bytes: 0,
                    change_bytes: 28,
                },
            ] {
                let mut reference = OrderedApplication::new(limits);
                let mut owned = OrderedApplication::new(limits);
                let mut points = make();
                let first = batch(0, 1);
                assert_eq!(
                    owned.install_owned_point_slot(
                        1,
                        Some(first),
                        &mut points,
                        &body,
                        MAX_BATCH,
                        keep
                    ),
                    Err(InstallError::Slot(SlotError::OutOfOrder))
                );
                assert!(points.iter().all(Option::is_some));
                assert_eq!(
                    owned.install_owned_point_slot(0, None, &mut points, &body, MAX_BATCH, keep),
                    Err(InstallError::Slot(SlotError::BatchKind))
                );
                assert_eq!(
                    owned.install_owned_point_slot(0, Some(first), &mut points, &body, 1, keep),
                    Err(InstallError::BatchTooLarge)
                );
                assert!(points.iter().all(Option::is_some));
                for sequence in 0..16 {
                    let slot = sequence * 3;
                    let id = batch(sequence / 2, 1 + sequence % 2);
                    let expected = reference
                        .install_fast_point_slot(slot, Some(id), &ops, MAX_BATCH, keep)
                        .unwrap();
                    let actual = owned
                        .install_owned_point_slot(
                            slot,
                            Some(id),
                            &mut points,
                            &body,
                            MAX_BATCH,
                            keep,
                        )
                        .unwrap();
                    assert_logical_installed(&actual, &expected);
                    assert_eq!(points.len(), ops.len());
                    assert!(points.iter().all(Option::is_none));
                    assert_eq!(
                        snapshot(&reference.application),
                        snapshot(&owned.application)
                    );
                    points.clear();
                    points.extend(make());
                    assert_eq!(
                        owned.install_owned_point_slot(
                            slot + 1,
                            Some(id),
                            &mut points,
                            &body,
                            MAX_BATCH,
                            keep
                        ),
                        Ok(PointInstalled::Replay)
                    );
                    assert!(points.iter().all(Option::is_some));
                    assert_eq!(
                        reference.install_fast_point_slot(
                            slot + 1,
                            Some(id),
                            &ops,
                            MAX_BATCH,
                            keep
                        ),
                        Ok(PointInstalled::Replay)
                    );
                    let mut vacant = Vec::new();
                    assert_eq!(
                        owned.install_owned_point_slot(
                            slot + 2,
                            None,
                            &mut vacant,
                            &body,
                            MAX_BATCH,
                            keep
                        ),
                        Ok(PointInstalled::Empty)
                    );
                    assert_eq!(
                        reference.install_fast_point_slot(slot + 2, None, &[], MAX_BATCH, keep),
                        Ok(PointInstalled::Empty)
                    );
                    assert_eq!(owned.next_slot(), reference.next_slot());
                    assert_eq!(
                        snapshot(&reference.application),
                        snapshot(&owned.application)
                    );
                }
            }
        }
    }

    #[test]
    fn owned_put_transfers_owner_and_delayed_reply_outlives_overwrite() {
        let limits = Limits {
            scan_entries: 1,
            delete_entries: 1,
            response_bytes: 8192,
            change_bytes: 16384,
        };
        let mut app = OrderedApplication::new(limits);
        let value = SharedPayload::from_vec(vec![0, 255, 9], 3).unwrap();
        let weak = value.weak();
        let mut points = vec![Some(OwnedPoint {
            key: PointKey::Scalar([0, 0, 0, 7]),
            action: PointAction::Put(value),
        })];
        assert_eq!(weak.strong_count(), 1);
        app.install_owned_point_slot(0, Some(batch(0, 1)), &mut points, &[], MAX_BATCH, false)
            .unwrap();
        assert!(points[0].is_none());
        assert_eq!(weak.strong_count(), 1);
        points.clear();
        points.push(Some(OwnedPoint {
            key: PointKey::Scalar([0, 0, 0, 7]),
            action: PointAction::Put(SharedPayload::from_vec(vec![], 0).unwrap()),
        }));
        let PointInstalled::Applied { results, .. } = app
            .install_owned_point_slot(1, Some(batch(1, 1)), &mut points, &[], MAX_BATCH, true)
            .unwrap()
        else {
            panic!("expected overwrite");
        };
        assert_eq!(weak.strong_count(), 1);
        points.clear();
        points.push(Some(OwnedPoint {
            key: PointKey::Scalar([0, 0, 0, 7]),
            action: PointAction::Delete,
        }));
        app.install_owned_point_slot(2, Some(batch(2, 1)), &mut points, &[], MAX_BATCH, false)
            .unwrap();
        assert_eq!(
            results[0]
                .as_ref()
                .unwrap()
                .value
                .as_ref()
                .unwrap()
                .as_slice(),
            &[0, 255, 9]
        );
        drop(results);
        assert_eq!(weak.strong_count(), 0);

        // A failed operation consumes its temporary owner without changing state.
        let mut app = OrderedApplication::new(Limits {
            change_bytes: 0,
            ..limits
        });
        let value = SharedPayload::from_vec(vec![1], 1).unwrap();
        let weak = value.weak();
        let mut points = vec![Some(OwnedPoint {
            key: PointKey::Scalar([0, 0, 0, 7]),
            action: PointAction::Put(value),
        })];
        let before = snapshot(&app.application);
        let PointInstalled::Applied { results, .. } = app
            .install_owned_point_slot(0, Some(batch(0, 1)), &mut points, &[], MAX_BATCH, false)
            .unwrap()
        else {
            panic!("expected positioned error");
        };
        assert_eq!(results, vec![Err(Error::ChangeLimit)]);
        assert!(points[0].is_none());
        assert_eq!(weak.strong_count(), 0);
        assert_eq!(snapshot(&app.application), before);
    }

    #[test]
    fn inline_value_boundaries_and_full_api_equivalence() {
        let limits = Limits {
            scan_entries: 16,
            delete_entries: 16,
            response_bytes: 65536,
            change_bytes: 65536,
        };
        let key = [0, 255, 0, 7];
        // Alternate small and large representations, including empty and
        // exact threshold, and retain results across later overwrites.
        let sizes = [8, 9, 0, 4096, 1, 256, 4, 16, 7, 32, 8, 64, 0];
        assert!(PointAction::put_bytes(&vec![0; 4097], 4096).is_none());
        for keep in [false, true] {
            let mut full = Application::new(limits);
            let mut direct = OrderedApplication::new(limits);
            let mut retained = Vec::new();
            for (slot, size) in sizes.into_iter().enumerate() {
                let bytes: Vec<u8> = (0..size).map(|i| (i * 37 + slot) as u8).collect();
                if size > 0 {
                    assert!(PointAction::put_bytes(&bytes, size - 1).is_none());
                }
                let action = PointAction::put_bytes(&bytes, size).unwrap();
                match &action {
                    PointAction::PutInline(value) => {
                        assert!(size <= INLINE_VALUE_CAPACITY);
                        assert_eq!(value.as_slice(), bytes.as_slice());
                        assert_eq!(value.materialize_shared().as_slice(), bytes.as_slice());
                    }
                    PointAction::Put(value) => {
                        assert!(size > INLINE_VALUE_CAPACITY);
                        assert_eq!(value.as_slice(), bytes.as_slice());
                    }
                    _ => panic!("expected a Put"),
                }
                let value = SharedPayload::from_vec(bytes, size).unwrap();
                let expected = compact_point(full.put(&key, &value, true), keep).0;
                let mut points = [Some(OwnedPoint {
                    key: PointKey::Scalar(key),
                    action,
                })];
                let PointInstalled::Applied { mut results, .. } = direct
                    .install_owned_point_slot(
                        slot as u64,
                        Some(batch(slot as u64, 1)),
                        &mut points,
                        &[],
                        MAX_BATCH,
                        keep,
                    )
                    .unwrap()
                else {
                    panic!("expected executed slot");
                };
                assert!(points[0].is_none());
                let result = results.pop().unwrap();
                assert_eq!(logical_point(&result), logical_point(&expected));
                let (_, stored) = direct.application.entries.get(&key).unwrap();
                assert_eq!(
                    matches!(stored.value, StoredValue::Inline(_)),
                    size <= INLINE_VALUE_CAPACITY
                );
                assert_eq!(stored.value.as_slice(), value.as_slice());
                assert_eq!(snapshot(&full), snapshot(&direct.application));
                for (keys_only, count_only) in [(false, false), (true, false), (false, true)] {
                    assert_eq!(
                        full.range(&Span::From(&[0]), 1, keys_only, count_only),
                        direct
                            .application
                            .range(&Span::From(&[0]), 1, keys_only, count_only)
                    );
                }
                let expected_read = full.exact_point_read(&key, keep);
                let actual_read = direct.application.exact_point_read(&key, keep);
                assert_eq!(logical_point(&actual_read), logical_point(&expected_read));
                let actual_value = actual_read.unwrap().value;
                if keep {
                    assert_eq!(
                        matches!(actual_value, Some(PointValue::Inline(_))),
                        size <= INLINE_VALUE_CAPACITY
                    );
                } else {
                    assert!(actual_value.is_none());
                }
                retained.push((result, expected));
            }
            // Exercise full Put and DeleteRange on an inline-populated
            // store; both must materialize complete previous/change images.
            let replacement = SharedPayload::from_vec(vec![255; 9], 9).unwrap();
            assert_eq!(
                full.put(&key, &replacement, true),
                direct.application.put(&key, &replacement, true)
            );
            assert_eq!(
                full.delete_range(&Span::Exact(&key), true),
                direct.application.delete_range(&Span::Exact(&key), true)
            );
            assert_eq!(snapshot(&full), snapshot(&direct.application));
            for (actual, expected) in retained {
                assert_eq!(logical_point(&actual), logical_point(&expected));
            }
        }
    }

    #[test]
    fn inline_value_mixed_keyspace_full_range_delete_and_limits() {
        let limits = Limits {
            scan_entries: 4,
            delete_entries: 4,
            response_bytes: 8192,
            change_bytes: 16384,
        };
        let mut reference = Application::new(limits);
        let mut direct = OrderedApplication::new(limits);
        let values = [&[0, 255, 1][..], &[7; 9][..], &[][..], &[255; 8][..]];
        let mut points = Vec::new();
        for (index, bytes) in values.into_iter().enumerate() {
            let key = (index as u32).to_be_bytes();
            let value = SharedPayload::from_vec(bytes.to_vec(), 4096).unwrap();
            reference.put(&key, &value, true).unwrap();
            points.push(Some(OwnedPoint {
                key: PointKey::Scalar(key),
                action: PointAction::put_bytes(bytes, 4096).unwrap(),
            }));
        }
        direct
            .install_owned_point_slot(0, Some(batch(0, 1)), &mut points, &[], MAX_BATCH, false)
            .unwrap();
        assert_eq!(snapshot(&reference), snapshot(&direct.application));
        let span = Span::From(&[0]);
        for limit in [0, 1, 3, 4] {
            for (keys_only, count_only) in [(false, false), (true, false), (false, true)] {
                assert_eq!(
                    reference.range(&span, limit, keys_only, count_only),
                    direct
                        .application
                        .range(&span, limit, keys_only, count_only)
                );
            }
        }
        for limited in [
            Limits {
                scan_entries: 2,
                delete_entries: 2,
                ..limits
            },
            Limits {
                response_bytes: 0,
                change_bytes: 0,
                ..limits
            },
        ] {
            reference.limits = limited;
            direct.application.limits = limited;
            assert_eq!(
                reference.range(&span, 0, false, false),
                direct.application.range(&span, 0, false, false)
            );
            assert_eq!(
                reference.delete_range(&span, true),
                direct.application.delete_range(&span, true)
            );
            assert_eq!(snapshot(&reference), snapshot(&direct.application));
        }
        reference.limits = limits;
        direct.application.limits = limits;
        assert_eq!(
            reference.delete_range(&span, true),
            direct.application.delete_range(&span, true)
        );
        assert_eq!(snapshot(&reference), snapshot(&direct.application));
    }

    // Diagnostic-only layout analogs: capacity is the only varied field.
    // These are not alternative executable application kernels.
    #[test]
    fn inline_value_layout_diagnostic() {
        use std::mem::{align_of, size_of};

        #[allow(dead_code)]
        struct Inline<const N: usize> {
            bytes: [u8; N],
            len: u8,
        }
        #[allow(dead_code)]
        enum Value<const N: usize> {
            Inline(Inline<N>),
            Heap(SharedPayload),
        }
        #[allow(dead_code)]
        struct Record<V> {
            value: V,
            create_revision: i64,
            mod_revision: i64,
            version: i64,
        }
        assert_eq!(size_of::<InlineValue>(), size_of::<Inline<8>>());
        println!(
            "inline_layout actual: payload={} inline={} stored_value={} stored={} descriptor_cell={} entry={} point_result={} alignment={}",
            size_of::<SharedPayload>(),
            size_of::<InlineValue>(),
            size_of::<StoredValue>(),
            size_of::<Stored>(),
            size_of::<Option<OwnedPoint>>(),
            size_of::<Entry>(),
            size_of::<PointResult>(),
            align_of::<Stored>()
        );
        println!(
            "inline_reply_layout: point_value={} optional_point_value={} applied_value={} legacy_optional_blob={}",
            size_of::<PointValue>(),
            size_of::<Option<PointValue>>(),
            size_of::<crate::binary::AppliedValue>(),
            size_of::<Option<crate::binary_store::Blob>>(),
        );
        println!(
            "inline_layout candidates: heap_record={} cap8_value={} cap8_record={} cap16_value={} cap16_record={} cap32_value={} cap32_record={}",
            size_of::<Record<SharedPayload>>(),
            size_of::<Value<8>>(),
            size_of::<Record<Value<8>>>(),
            size_of::<Value<16>>(),
            size_of::<Record<Value<16>>>(),
            size_of::<Value<32>>(),
            size_of::<Record<Value<32>>>()
        );
    }

    // Compare the two representations through the same real consuming
    // installer. This is elapsed time, not CPU time or allocator telemetry.
    // Setup populates all keys outside the measured interval.
    #[test]
    #[ignore = "diagnostic benchmark, not a timing assertion"]
    fn inline_value_kernel_diagnostic() {
        use std::hint::black_box;
        use std::time::Instant;

        fn parameter(name: &str, default: usize, min: usize, max: usize) -> usize {
            let value = std::env::var(name)
                .ok()
                .map(|text| text.parse::<usize>().unwrap())
                .unwrap_or(default);
            assert!((min..=max).contains(&value), "{name}");
            value
        }
        let keys = parameter("RABIA_INLINE_DIAG_KEYS", 64, 64, 131072);
        let size = parameter("RABIA_INLINE_DIAG_VALUE_BYTES", 8, 0, 4096);
        let blocks = parameter("RABIA_INLINE_DIAG_BLOCKS", 1024, 1, 100000);
        let writes = parameter("RABIA_INLINE_DIAG_WRITE_PCT", 50, 0, 100);
        assert!(keys.is_power_of_two());
        let value: Vec<u8> = (0..size).map(|i| (i * 37) as u8).collect();
        let limits = Limits {
            scan_entries: 1,
            delete_entries: 1,
            response_bytes: 8192,
            change_bytes: 16384,
        };
        let reverse = parameter("RABIA_INLINE_DIAG_REVERSE", 0, 0, 1) != 0;
        for inline in [reverse, !reverse] {
            let make_put = || {
                if inline {
                    PointAction::put_bytes(&value, 4096).unwrap()
                } else {
                    PointAction::Put(SharedPayload::from_vec(value.clone(), 4096).unwrap())
                }
            };
            let mut app = OrderedApplication::new(limits);
            let mut points = Vec::with_capacity(MAX_BATCH);
            let mut slot = 0u64;
            for first in (0..keys).step_by(MAX_BATCH) {
                points.clear();
                for index in first..(first + MAX_BATCH).min(keys) {
                    points.push(Some(OwnedPoint {
                        key: PointKey::Scalar((index as u32).to_be_bytes()),
                        action: make_put(),
                    }));
                }
                app.install_owned_point_slot(
                    slot,
                    Some(batch(slot, 1)),
                    &mut points,
                    &[],
                    MAX_BATCH,
                    false,
                )
                .unwrap();
                slot += 1;
            }
            let mut run = |block: usize| {
                points.clear();
                for i in 0..MAX_BATCH {
                    let ordinal = block * MAX_BATCH + i;
                    let index = ordinal.wrapping_mul(48271) % keys;
                    let action = if (ordinal * 37 + block) % 100 < writes {
                        make_put()
                    } else {
                        PointAction::Get
                    };
                    points.push(Some(OwnedPoint {
                        key: PointKey::Scalar((index as u32).to_be_bytes()),
                        action,
                    }));
                }
                let result = app
                    .install_owned_point_slot(
                        slot,
                        Some(batch(slot, 1)),
                        &mut points,
                        &[],
                        MAX_BATCH,
                        block.is_multiple_of(3),
                    )
                    .unwrap();
                slot += 1;
                drop(black_box(result));
            };
            for block in 0..16 {
                run(block);
            }
            let start = Instant::now();
            for block in 16..blocks + 16 {
                run(block);
            }
            println!(
                "inline_kernel keys={keys} bytes={size} write_pct={writes} inline={inline} ops={} elapsed_ns_per_op={:.2}",
                blocks * MAX_BATCH,
                start.elapsed().as_nanos() as f64 / (blocks * MAX_BATCH) as f64
            );
        }
    }

    #[test]
    fn exact_point_projection_matches_full_range_at_limits() {
        for scan_entries in [0, 1, 2] {
            for response_bytes in [0, 24, 25, 26, 27, 28, 29, 4096] {
                for bytes in [&[][..], &[0, 255, 1][..]] {
                    let mut app = Application::new(Limits {
                        scan_entries,
                        response_bytes,
                        ..LIMITS
                    });
                    put(&mut app, b"k", bytes, false).unwrap();
                    let before = snapshot(&app);
                    for key in [&[][..], b"k".as_slice(), b"missing".as_slice()] {
                        for keep_value in [false, true] {
                            let full = app.range(&Span::Exact(key), 1, false, false);
                            let expected = compact_point(full, keep_value).0;
                            let direct = app.exact_point_read(key, keep_value);
                            assert_eq!(direct, expected);
                            let actual = app.execute_fast_point(
                                &Operation::Range {
                                    span: Span::Exact(key),
                                    limit: 1,
                                    keys_only: false,
                                    count_only: false,
                                },
                                keep_value,
                            );
                            assert_eq!(actual, expected);
                            assert_eq!(snapshot(&app), before);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn ordered_install_rejects_invalid_envelopes_before_application() {
        let mut app = OrderedApplication::new(LIMITS);
        let id = batch(0, 1);
        let value = SharedPayload::from_vec(vec![7], 1).unwrap();
        let put = || Operation::Put {
            key: b"a",
            value: &value,
            prev_kv: false,
        };
        assert_eq!(
            app.install(Slot(1), Some(id), &[put()]),
            Err(InstallError::Slot(SlotError::OutOfOrder))
        );
        assert_eq!(
            app.install(Slot(0), Some(id), &[]),
            Err(InstallError::Slot(SlotError::BatchKind))
        );
        assert_eq!(
            app.install(Slot(0), None, &[put()]),
            Err(InstallError::Slot(SlotError::BatchKind))
        );
        let oversize: Vec<_> = (0..MAX_BATCH + 1).map(|_| put()).collect();
        assert_eq!(
            app.install(Slot(0), Some(id), &oversize),
            Err(InstallError::BatchTooLarge)
        );
        assert_eq!(app.next_slot(), Slot(0));
        assert_eq!(app.revision(), 1);
        assert!(matches!(
            app.install(Slot(0), Some(id), &[put()]),
            Ok(Installed::Applied { .. })
        ));
        assert_eq!(
            app.install(Slot(0), Some(id), &[put()]),
            Err(InstallError::Slot(SlotError::OutOfOrder))
        );
        assert_eq!(app.next_slot(), Slot(1));
        assert_eq!(app.revision(), 2);
    }

    fn put(
        app: &mut Application,
        key: &[u8],
        value: &[u8],
        prev_kv: bool,
    ) -> Result<Applied, Error> {
        let value = SharedPayload::from_vec(value.to_vec(), value.len()).unwrap();
        app.apply(Operation::Put {
            key,
            value: &value,
            prev_kv,
        })
    }

    fn range(
        app: &Application,
        span: Span<'_>,
        limit: i64,
        keys_only: bool,
        count_only: bool,
    ) -> Result<Applied, Error> {
        app.range(&span, limit, keys_only, count_only)
    }

    fn snapshot(app: &Application) -> (i64, Vec<Entry>) {
        let mut entries = Vec::new();
        let mut cursor = app.entries.range(b"", None);
        while let Some((key, stored)) = cursor.next() {
            entries.push(stored.entry(key, false));
        }
        (app.revision(), entries)
    }

    #[test]
    fn stable_index_range_and_prefix_match_independent_filtering() {
        let alphabet = [0, 1, 127, 128, 254, 255];
        let mut keys = Vec::new();
        for a in alphabet {
            keys.push(vec![a]);
            for b in alphabet {
                keys.push(vec![a, b]);
            }
        }
        keys.push(vec![255, 255, 0]);
        let mut app = Application::new(Limits {
            scan_entries: keys.len(),
            ..LIMITS
        });
        for key in keys.iter().rev() {
            put(&mut app, key, b"value", false).unwrap();
        }
        let selected = |span| {
            let out = range(&app, span, 0, true, false).unwrap();
            let Response::Range {
                entries,
                count,
                more,
            } = out.response
            else {
                panic!()
            };
            assert_eq!(entries.len(), count);
            assert!(!more);
            entries
                .iter()
                .map(|entry| entry.key.to_vec())
                .collect::<Vec<_>>()
        };
        for lo in &keys {
            let expected: Vec<_> = keys
                .iter()
                .filter(|key| key.starts_with(lo))
                .cloned()
                .collect();
            assert_eq!(selected(Span::prefix(lo).unwrap()), expected);
            for hi in &keys {
                let expected: Vec<_> = keys
                    .iter()
                    .filter(|key| *key >= lo && *key < hi)
                    .cloned()
                    .collect();
                assert_eq!(
                    selected(Span::HalfOpen {
                        start: lo,
                        end: Cow::Borrowed(hi)
                    }),
                    expected
                );
            }
        }
    }

    #[test]
    fn byte_spans_and_range_projection() {
        let mut app = Application::new(LIMITS);
        for key in [
            b"\xff\x00".as_slice(),
            b"a",
            b"\0",
            b"\xff",
            b"a\xff\0",
            b"b",
            b"a\xff",
        ] {
            put(&mut app, key, b"v", false).unwrap();
        }
        let cases = [
            (Span::Exact(b"\0"), vec![b"\0".as_slice()]),
            (Span::Exact(b"a"), vec![b"a".as_slice()]),
            (
                Span::prefix(b"a\xff").unwrap(),
                vec![b"a\xff".as_slice(), b"a\xff\0"],
            ),
            (
                Span::prefix(b"\xff").unwrap(),
                vec![b"\xff".as_slice(), b"\xff\x00"],
            ),
            (
                Span::HalfOpen {
                    start: b"b",
                    end: Cow::Borrowed(b"b"),
                },
                vec![],
            ),
            (
                Span::HalfOpen {
                    start: b"b",
                    end: Cow::Borrowed(b"a"),
                },
                vec![],
            ),
        ];
        for (span, keys) in cases {
            let output = range(&app, span, 0, false, false).unwrap();
            let Response::Range {
                entries,
                count,
                more,
            } = output.response
            else {
                panic!()
            };
            assert_eq!(
                entries.iter().map(|e| e.key.as_ref()).collect::<Vec<_>>(),
                keys
            );
            assert_eq!(count, keys.len());
            assert!(!more);
            assert!(output.changes.is_empty());
        }
        let start = Span::From(b"a");
        let output = range(&app, start.clone(), 1, true, false).unwrap();
        let Response::Range {
            entries,
            count,
            more,
        } = output.response
        else {
            panic!()
        };
        assert_eq!((count, more, entries.len()), (6, true, 1));
        assert_eq!(entries[0].key.as_ref(), b"a");
        assert!(entries[0].value.is_none());
        assert_eq!(entries[0].create_revision, 3);
        assert_eq!(
            range(&app, start.clone(), 1, true, true).unwrap().response,
            Response::Range {
                entries: vec![],
                count: 6,
                more: false
            }
        );
        assert_eq!(
            range(&app, start, -1, false, false),
            Err(Error::InvalidLimit)
        );
        assert_eq!(Span::prefix(b""), Err(Error::InvalidSpan));
    }

    #[test]
    fn metadata_content_identity_and_ordered_changes() {
        let mut app = Application::new(LIMITS);
        let key = Vec::from(b"b");
        let other_allocation = key.clone();
        assert_ne!(key.as_ptr(), other_allocation.as_ptr());
        let first = put(&mut app, &key, b"", true).unwrap();
        assert_eq!(first.response, Response::Put { previous: None });
        assert_eq!(first.revision, 2);
        let identical = put(&mut app, &other_allocation, b"", true).unwrap();
        let Response::Put {
            previous: Some(previous),
        } = identical.response
        else {
            panic!()
        };
        assert_eq!(previous.value.unwrap().as_slice(), b"");
        let updated = identical.changes[0].after.as_ref().unwrap();
        assert_eq!(
            (
                identical.revision,
                updated.create_revision,
                updated.mod_revision,
                updated.version
            ),
            (3, 2, 3, 2)
        );
        assert_eq!(snapshot(&app).1.len(), 1);
        put(&mut app, b"a", b"A", false).unwrap();
        put(&mut app, b"z", b"Z", false).unwrap();
        let no_op = app.delete_range(&Span::Exact(b"missing"), true).unwrap();
        assert_eq!(no_op.revision, 5);
        assert!(no_op.changes.is_empty());
        let deleted = app
            .delete_range(
                &Span::HalfOpen {
                    start: b"a",
                    end: Cow::Borrowed(b"z"),
                },
                true,
            )
            .unwrap();
        assert_eq!(deleted.revision, 6);
        let Response::DeleteRange {
            deleted: count,
            previous,
        } = deleted.response
        else {
            panic!()
        };
        assert_eq!(count, 2);
        for (i, key) in [b"a", b"b"].into_iter().enumerate() {
            assert_eq!(previous[i].key.as_ref(), key);
            assert_eq!(
                deleted.changes[i],
                Change {
                    revision: 6,
                    ordinal: i,
                    before: Some(previous[i].clone()),
                    after: None
                }
            );
        }
        assert_eq!(snapshot(&app).1.len(), 1);
        assert!(app.entries.get(b"z").is_some());
        let recreated = put(&mut app, b"b", b"new", true).unwrap();
        let entry = recreated.changes[0].after.as_ref().unwrap();
        assert_eq!(
            (entry.create_revision, entry.mod_revision, entry.version),
            (7, 7, 1)
        );
    }

    #[test]
    fn limits_are_inclusive_and_fail_atomically() {
        for (limits, error) in [
            (
                Limits {
                    scan_entries: 1,
                    ..LIMITS
                },
                Error::ScanLimit,
            ),
            (
                Limits {
                    delete_entries: 1,
                    ..LIMITS
                },
                Error::DeleteLimit,
            ),
            (
                Limits {
                    response_bytes: 51,
                    ..LIMITS
                },
                Error::ResponseLimit,
            ),
            (
                Limits {
                    change_bytes: 51,
                    ..LIMITS
                },
                Error::ChangeLimit,
            ),
        ] {
            let mut app = Application::new(limits);
            put(&mut app, b"a", b"1", false).unwrap();
            put(&mut app, b"b", b"2", false).unwrap();
            let before = snapshot(&app);
            assert_eq!(app.delete_range(&Span::From(b"a"), true), Err(error));
            assert_eq!(snapshot(&app), before);
        }
        let mut app = Application::new(Limits {
            scan_entries: 2,
            delete_entries: 2,
            response_bytes: 52,
            change_bytes: 52,
        });
        put(&mut app, b"a", b"1", false).unwrap();
        put(&mut app, b"b", b"2", false).unwrap();
        assert!(range(&app, Span::From(b"a"), 0, false, false).is_ok());
        assert!(app.delete_range(&Span::From(b"a"), true).is_ok());
        let mut app = Application::new(Limits {
            scan_entries: 1,
            response_bytes: 25,
            change_bytes: 51,
            ..LIMITS
        });
        put(&mut app, b"a", b"1", false).unwrap();
        assert_eq!(
            range(&app, Span::Exact(b"a"), 0, false, false),
            Err(Error::ResponseLimit)
        );
        assert!(range(&app, Span::Exact(b"a"), 0, true, false).is_ok());
        let before = snapshot(&app);
        assert_eq!(put(&mut app, b"a", b"1", true), Err(Error::ResponseLimit));
        assert_eq!(put(&mut app, b"a", b"1", false), Err(Error::ChangeLimit));
        assert_eq!(snapshot(&app), before);
        put(&mut app, b"b", b"2", false).unwrap();
        assert_eq!(
            range(&app, Span::From(b"a"), 1, true, false),
            Err(Error::ScanLimit)
        );
        assert_eq!(
            range(&app, Span::From(b"a"), 1, false, true),
            Err(Error::ScanLimit)
        );
    }

    #[test]
    fn exhausted_counters_preserve_state() {
        let mut app = Application::new(LIMITS);
        put(&mut app, b"a", b"1", false).unwrap();
        app.entries.get_mut(b"a".as_slice()).unwrap().version = i64::MAX;
        let before = snapshot(&app);
        assert_eq!(
            put(&mut app, b"a", b"different", false),
            Err(Error::CounterExhausted)
        );
        assert_eq!(snapshot(&app), before);
        app.revision = i64::MAX;
        let before = snapshot(&app);
        assert_eq!(
            put(&mut app, b"b", b"1", false),
            Err(Error::CounterExhausted)
        );
        assert_eq!(
            app.delete_range(&Span::Exact(b"a"), false),
            Err(Error::CounterExhausted)
        );
        assert!(app.delete_range(&Span::Exact(b"b"), false).is_ok());
        assert_eq!(snapshot(&app), before);
    }
}
