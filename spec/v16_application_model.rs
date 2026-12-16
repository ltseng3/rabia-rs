//! Abstract V16a current-state semantics. No production representation.
//! Proof scope: keyspace and revision transitions; runtime refinement is open.
use vstd::prelude::*;

verus! {

pub type Key = Seq<u8>;

pub open spec fn max_revision() -> int { 9223372036854775807 }

pub struct Entry {
    pub value: Seq<u8>,
    pub create_revision: int,
    pub mod_revision: int,
    pub version: int,
}

pub struct Keyspace {
    pub revision: int,
    pub entries: Map<Key, Entry>,
}

pub struct Span {
    pub start: Key,
    pub end: Option<Key>,
    pub unbounded: bool,
}

pub open spec fn valid_entry(e: Entry, rev: int) -> bool {
    1 <= e.create_revision <= e.mod_revision <= rev
        && 1 <= e.version <= max_revision()
}

pub open spec fn valid(s: Keyspace) -> bool {
    1 <= s.revision <= max_revision()
        && forall|key: Key| #[trigger] s.entries.contains_key(key)
            ==> key.len() > 0 && valid_entry(s.entries[key], s.revision)
}

pub open spec fn initial() -> Keyspace {
    Keyspace { revision: 1, entries: Map::empty() }
}

pub open spec fn lookup(s: Keyspace, key: Key) -> Option<Entry> {
    if s.entries.contains_key(key) { Some(s.entries[key]) } else { None }
}

pub open spec fn lex_lt(a: Key, b: Key) -> bool {
    (a.len() < b.len() && b.take(a.len() as int) == a)
    || exists|i: int| #![trigger a[i], b[i]]
        0 <= i < a.len() && i < b.len()
        && a.take(i) == b.take(i) && a[i] < b[i]
}

pub open spec fn span_valid(span: Span) -> bool {
    span.start.len() > 0 && (!span.unbounded || span.end.is_none())
}

pub open spec fn in_span(span: Span, key: Key) -> bool {
    let lower = span.start == key || lex_lt(span.start, key);
    if span.unbounded { lower }
    else {
        match span.end {
            None => key == span.start,
            Some(end) => lower && lex_lt(key, end),
        }
    }
}

pub open spec fn matching(s: Keyspace, span: Span) -> Set<Key> {
    s.entries.dom().filter(|key: Key| in_span(span, key))
}

// Range returns the exact ordered prefix of the matching set. This is a
// relational contract, not a claim that an executable cursor implements it.
pub open spec fn range_keys(s: Keyspace, span: Span, limit: int, keys: Seq<Key>) -> bool {
    let matches = matching(s, span);
    &&& span_valid(span)
    &&& 0 <= limit <= max_revision()
    &&& keys.len() == if limit == 0 || matches.len() <= limit {
        matches.len()
    } else { limit as nat }
    &&& keys.no_duplicates()
    &&& forall|i: int| 0 <= i < keys.len() ==> matches.contains(#[trigger] keys[i])
    &&& forall|i: int, j: int| 0 <= i < j < keys.len() ==>
        lex_lt(#[trigger] keys[i], #[trigger] keys[j])
    &&& forall|key: Key| #[trigger] matches.contains(key) && !keys.contains(key) ==>
        forall|i: int| 0 <= i < keys.len() ==> lex_lt(#[trigger] keys[i], key)
}

pub open spec fn range_count(s: Keyspace, span: Span) -> nat {
    matching(s, span).len()
}

pub open spec fn range_more(s: Keyspace, span: Span, keys: Seq<Key>) -> bool {
    keys.len() < range_count(s, span)
}

pub enum Status { Ok, Invalid, Exhausted }

pub struct PutOutcome {
    pub next: Keyspace,
    pub previous: Option<Entry>,
    pub status: Status,
}

pub open spec fn put(s: Keyspace, key: Key, value: Seq<u8>) -> PutOutcome {
    if key.len() == 0 {
        PutOutcome { next: s, previous: None, status: Status::Invalid }
    } else if s.revision >= max_revision()
        || (s.entries.contains_key(key) && s.entries[key].version >= max_revision()) {
        PutOutcome { next: s, previous: None, status: Status::Exhausted }
    } else {
        let entry = Entry {
            value,
            create_revision: if s.entries.contains_key(key) {
                s.entries[key].create_revision
            } else { s.revision + 1 },
            mod_revision: s.revision + 1,
            version: if s.entries.contains_key(key) {
                s.entries[key].version + 1
            } else { 1 },
        };
        PutOutcome {
            next: Keyspace { revision: s.revision + 1, entries: s.entries.insert(key, entry) },
            previous: lookup(s, key),
            status: Status::Ok,
        }
    }
}

pub struct DeleteOutcome {
    pub next: Keyspace,
    pub removed: Map<Key, Entry>,
    pub status: Status,
}

pub open spec fn delete(s: Keyspace, span: Span) -> DeleteOutcome {
    let keys = matching(s, span);
    if !span_valid(span) {
        DeleteOutcome { next: s, removed: Map::empty(), status: Status::Invalid }
    } else if keys.is_empty() {
        DeleteOutcome { next: s, removed: Map::empty(), status: Status::Ok }
    } else if s.revision >= max_revision() {
        DeleteOutcome { next: s, removed: Map::empty(), status: Status::Exhausted }
    } else {
        DeleteOutcome {
            next: Keyspace { revision: s.revision + 1, entries: s.entries.remove_keys(keys) },
            removed: s.entries.restrict(keys),
            status: Status::Ok,
        }
    }
}

pub proof fn initial_valid()
    ensures valid(initial())
{
}

pub proof fn put_contract(s: Keyspace, key: Key, value: Seq<u8>)
    requires valid(s)
    ensures
        valid(put(s, key, value).next),
        put(s, key, value).status is Ok ==> {
            let r = put(s, key, value);
            &&& r.next.revision == s.revision + 1
            &&& r.previous == lookup(s, key)
            &&& r.next.entries.contains_key(key)
            &&& r.next.entries[key].value == value
            &&& r.next.entries[key].mod_revision == r.next.revision
            &&& if s.entries.contains_key(key) {
                r.next.entries[key].create_revision == s.entries[key].create_revision
                    && r.next.entries[key].version == s.entries[key].version + 1
            } else {
                r.next.entries[key].create_revision == r.next.revision
                    && r.next.entries[key].version == 1
            }
        },
        !(put(s, key, value).status is Ok) ==> put(s, key, value).next == s,
        forall|other: Key| other != key ==>
            #[trigger] lookup(put(s, key, value).next, other) == lookup(s, other),
{
    let r = put(s, key, value);
    if r.status is Ok {
        assert(r.next.entries.contains_key(key));
        if s.entries.contains_key(key) {
            assert(valid_entry(s.entries[key], s.revision));
        }
        assert(valid_entry(r.next.entries[key], r.next.revision));
        assert forall|other: Key| #[trigger] r.next.entries.contains_key(other)
            implies other.len() > 0 && valid_entry(r.next.entries[other], r.next.revision) by {
            if other != key {
                assert(s.entries.contains_key(other));
                assert(r.next.entries[other] == s.entries[other]);
                assert(valid_entry(s.entries[other], s.revision));
            }
        }
        assert(valid(r.next));
    }
    assert forall|other: Key| other != key
        implies #[trigger] lookup(r.next, other) == lookup(s, other) by {
        if r.status is Ok {
            assert(r.next.entries.contains_key(other) == s.entries.contains_key(other));
            if s.entries.contains_key(other) {
                assert(r.next.entries[other] == s.entries[other]);
            }
        }
    }
}

pub proof fn delete_contract(s: Keyspace, span: Span)
    requires valid(s)
    ensures
        valid(delete(s, span).next),
        !(delete(s, span).status is Ok) ==> delete(s, span).next == s,
        delete(s, span).status is Ok ==> {
            let r = delete(s, span);
            let keys = matching(s, span);
            &&& r.removed.dom() =~= keys
            &&& r.next.revision == s.revision + if keys.is_empty() { 0int } else { 1int }
            &&& forall|key: Key| #[trigger] keys.contains(key)
                ==> !r.next.entries.contains_key(key) && r.removed[key] == s.entries[key]
            &&& forall|key: Key| !keys.contains(key)
                ==> #[trigger] lookup(r.next, key) == lookup(s, key)
        },
{
    let r = delete(s, span);
    let keys = matching(s, span);
    if r.status is Ok {
        assert(r.removed.dom() =~= keys);
        assert forall|key: Key| #[trigger] keys.contains(key)
            implies !r.next.entries.contains_key(key) && r.removed[key] == s.entries[key] by {
            assert(s.entries.contains_key(key));
        }
        assert forall|key: Key| !keys.contains(key)
            implies #[trigger] lookup(r.next, key) == lookup(s, key) by {
            assert(r.next.entries.contains_key(key) == s.entries.contains_key(key));
            if s.entries.contains_key(key) {
                assert(r.next.entries[key] == s.entries[key]);
            }
        }
        assert forall|key: Key| #[trigger] r.next.entries.contains_key(key)
            implies key.len() > 0 && valid_entry(r.next.entries[key], r.next.revision) by {
            assert(s.entries.contains_key(key));
            assert(r.next.entries[key] == s.entries[key]);
            assert(valid_entry(s.entries[key], s.revision));
        }
        assert(valid(r.next));
    }
}

// Concrete non-vacuity witness: same-value Put creates a new revision,
// exact Delete removes the key, and recreation resets metadata.
pub proof fn lifecycle_witness()
    ensures true
{
    let key = seq![42u8];
    let value = Seq::<u8>::empty();
    let a = initial();
    initial_valid();
    put_contract(a, key, value);
    let b = put(a, key, value);
    assert(b.status is Ok);
    assert(b.next.revision == 2);
    put_contract(b.next, key, value);
    let c = put(b.next, key, value);
    assert(c.status is Ok);
    assert(c.next.revision == 3);
    assert(c.next.entries[key].version == 2);
    let span = Span { start: key, end: None, unbounded: false };
    delete_contract(c.next, span);
    let d = delete(c.next, span);
    assert(matching(c.next, span).contains(key));
    assert(d.status is Ok);
    assert(d.next.revision == 4);
    assert(!d.next.entries.contains_key(key));
    put_contract(d.next, key, value);
    let e = put(d.next, key, value);
    assert(e.status is Ok);
    assert(e.next.revision == 5);
    assert(e.next.entries[key].create_revision == 5);
    assert(e.next.entries[key].version == 1);
}

} // verus!

fn main() {}
