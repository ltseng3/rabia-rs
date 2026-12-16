//! Experimental sequential current-state application for normalized byte operations.
//! The server does not dispatch commands to this module.

use crate::application_order::{ApplicationOrder, Install};
pub use crate::application_slot::SlotError;
use crate::batch::BatchId;
use crate::payload::SharedPayload;
use crate::v16_limits::{charge_entry, next_counter};
use crate::{MAX_BATCH, Slot};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Span<'a> {
    Exact(&'a [u8]),
    HalfOpen { start: &'a [u8], end: Cow<'a, [u8]> },
    From(&'a [u8]),
}

impl<'a> Span<'a> {
    /// Normalize an unsigned-byte prefix to an interval.
    pub fn prefix(prefix: &'a [u8]) -> Result<Self, Error> {
        if prefix.is_empty() {
            return Err(Error::InvalidSpan);
        }
        let Some(last) = prefix.iter().rposition(|&byte| byte != u8::MAX) else {
            return Ok(Self::From(prefix));
        };
        let mut end = prefix[..=last].to_vec();
        end[last] += 1;
        Ok(Self::HalfOpen {
            start: prefix,
            end: Cow::Owned(end),
        })
    }

    fn start(&self) -> &[u8] {
        match self {
            Self::Exact(start) | Self::HalfOpen { start, .. } | Self::From(start) => start,
        }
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
    value: SharedPayload,
    create_revision: i64,
    mod_revision: i64,
    version: i64,
}

impl Stored {
    fn entry(&self, key: &Arc<[u8]>, keys_only: bool) -> Entry {
        Entry {
            key: Arc::clone(key),
            value: (!keys_only).then(|| self.value.share()),
            create_revision: self.create_revision,
            mod_revision: self.mod_revision,
            version: self.version,
        }
    }
}

pub struct Application {
    entries: BTreeMap<Arc<[u8]>, Stored>,
    revision: i64,
    limits: Limits,
}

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

/// Applies normalized operations at the global ordered application boundary.
pub struct OrderedApplication {
    application: Application,
    order: ApplicationOrder,
}

impl OrderedApplication {
    pub fn new(limits: Limits) -> Self {
        Self {
            application: Application::new(limits),
            order: ApplicationOrder::default(),
        }
    }

    pub fn next_slot(&self) -> Slot {
        Slot(self.order.next())
    }

    pub fn revision(&self) -> i64 {
        self.application.revision()
    }

    /// Install a decision whose provenance and immutable batch identity were
    /// validated by the ordering layer. Empty and replayed slots advance
    /// the cursor without executing operations or generating reply entries.
    /// Each operation in a new batch occupies its original reply position,
    /// including operations rejected by the application.
    pub fn install(
        &mut self,
        slot: Slot,
        batch: Option<BatchId>,
        operations: &[Operation<'_>],
    ) -> Result<Installed, InstallError> {
        if operations.len() > MAX_BATCH {
            return Err(InstallError::BatchTooLarge);
        }
        match self
            .order
            .install(slot, batch, operations.is_empty())
            .map_err(InstallError::Slot)?
        {
            Install::Empty => Ok(Installed::Empty),
            Install::Replay => Ok(Installed::Replay),
            Install::Execute(batch) => Ok(Installed::Applied {
                batch,
                results: operations
                    .iter()
                    .map(|op| self.application.execute(op))
                    .collect(),
            }),
        }
    }
}

impl Application {
    pub fn new(limits: Limits) -> Self {
        Self {
            entries: BTreeMap::new(),
            revision: 1,
            limits,
        }
    }

    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// Execute one already ordered, normalized operation. Errors leave the
    /// map and revision intact and produce no changes.
    pub fn apply(&mut self, operation: Operation<'_>) -> Result<Applied, Error> {
        self.execute(&operation)
    }

    fn execute(&mut self, operation: &Operation<'_>) -> Result<Applied, Error> {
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

    fn matching<'a>(
        &'a self,
        span: &Span<'_>,
    ) -> impl Iterator<Item = (&'a Arc<[u8]>, &'a Stored)> + use<'a> {
        // This is the only seeked traversal boundary. Bounds are borrowed
        // during the tree seek, and the returned iterator borrows the map.
        let (exact, interval) = match span {
            Span::Exact(key) => (self.entries.get_key_value(*key), None),
            Span::HalfOpen { start, end } if *start < end.as_ref() => (
                None,
                Some(
                    self.entries
                        .range::<[u8], _>((Included(*start), Excluded(end.as_ref()))),
                ),
            ),
            Span::HalfOpen { .. } => (None, None),
            Span::From(start) => (
                None,
                Some(self.entries.range::<[u8], _>((Included(*start), Unbounded))),
            ),
        };
        exact.into_iter().chain(interval.into_iter().flatten())
    }

    fn range(
        &self,
        span: &Span<'_>,
        limit: i64,
        keys_only: bool,
        count_only: bool,
    ) -> Result<Applied, Error> {
        if span.start().is_empty() {
            return Err(Error::InvalidSpan);
        }
        if limit < 0 {
            return Err(Error::InvalidLimit);
        }
        let max_results = if limit == 0 {
            usize::MAX
        } else {
            usize::try_from(limit).unwrap_or(usize::MAX)
        };
        let mut entries = Vec::new();
        let mut response_bytes = 0;
        let mut count = 0;
        for (key, stored) in self.matching(span) {
            if count == self.limits.scan_entries {
                return Err(Error::ScanLimit);
            }
            count += 1;
            if !count_only && entries.len() < max_results {
                let value_len = if keys_only {
                    0
                } else {
                    stored.value.as_slice().len()
                };
                response_bytes = charge_entry(
                    response_bytes,
                    key.len(),
                    value_len,
                    self.limits.response_bytes,
                )
                .ok_or(Error::ResponseLimit)?;
                entries.push(stored.entry(key, keys_only));
            }
        }
        Ok(Applied {
            revision: self.revision,
            response: Response::Range {
                more: !count_only && entries.len() < count,
                entries,
                count,
            },
            changes: Vec::new(),
        })
    }

    fn put(&mut self, key: &[u8], value: &SharedPayload, prev_kv: bool) -> Result<Applied, Error> {
        if key.is_empty() {
            return Err(Error::EmptyKey);
        }
        let revision = next_counter(self.revision).ok_or(Error::CounterExhausted)?;
        let old = self.entries.get_key_value(key);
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
        let (key, before) = match old {
            Some((key, stored)) => (Arc::clone(key), Some(stored.entry(key, false))),
            None => (Arc::<[u8]>::from(key), None),
        };
        let stored = Stored {
            value: value.share(),
            create_revision,
            mod_revision: revision,
            version,
        };
        let after = stored.entry(&key, false);
        let previous = if prev_kv { before.clone() } else { None };
        let changes = vec![Change {
            revision,
            ordinal: 0,
            before,
            after: Some(after),
        }];
        self.entries.insert(key, stored);
        self.revision = revision;
        Ok(Applied {
            revision,
            response: Response::Put { previous },
            changes,
        })
    }

    fn delete_range(&mut self, span: &Span<'_>, prev_kv: bool) -> Result<Applied, Error> {
        if span.start().is_empty() {
            return Err(Error::InvalidSpan);
        }
        let mut matches = Vec::new();
        let mut change_bytes = 0;
        let mut response_bytes = 0;
        for (key, stored) in self.matching(span) {
            if matches.len() == self.limits.scan_entries {
                return Err(Error::ScanLimit);
            }
            if matches.len() == self.limits.delete_entries {
                return Err(Error::DeleteLimit);
            }
            let len = stored.value.as_slice().len();
            change_bytes = charge_entry(change_bytes, key.len(), len, self.limits.change_bytes)
                .ok_or(Error::ChangeLimit)?;
            if prev_kv {
                response_bytes =
                    charge_entry(response_bytes, key.len(), len, self.limits.response_bytes)
                        .ok_or(Error::ResponseLimit)?;
            }
            matches.push(stored.entry(key, false));
        }
        let deleted = matches.len();
        let revision = if deleted == 0 {
            self.revision
        } else {
            next_counter(self.revision).ok_or(Error::CounterExhausted)?
        };
        let previous = if prev_kv { matches.clone() } else { Vec::new() };
        let mut changes = Vec::with_capacity(deleted);
        for (ordinal, before) in matches.into_iter().enumerate() {
            self.entries.remove(before.key.as_ref());
            changes.push(Change {
                revision,
                ordinal,
                before: Some(before),
                after: None,
            });
        }
        self.revision = revision;
        Ok(Applied {
            revision,
            response: Response::DeleteRange { deleted, previous },
            changes,
        })
    }
}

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
        for (key, stored) in &app.entries {
            entries.push(stored.entry(key, false));
        }
        (app.revision(), entries)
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
        assert_eq!(app.entries.len(), 1);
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
        assert_eq!(app.entries.len(), 1);
        assert!(app.entries.contains_key(b"z".as_slice()));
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
