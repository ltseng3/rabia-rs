//! Trusted contracts for the stable standard-library byte index.
//!
//! Each trusted body forwards to one standard-library operation. The logical
//! map is keyed by byte contents. No candidate application transition lives
//! in this module.
use std::collections::{BTreeMap, btree_map};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

pub open spec fn key_view(key: &Arc<[u8]>) -> Seq<u8> {
    (**key)@
}

pub open spec fn lex_lt(a: Seq<u8>, b: Seq<u8>) -> bool {
    (a.len() < b.len() && b.take(a.len() as int) == a)
        || exists|i: int| #![trigger a[i], b[i]]
            0 <= i < a.len() && i < b.len() && a.take(i) == b.take(i) && a[i] < b[i]
}

pub open spec fn key_in(key: Seq<u8>, start: Seq<u8>, end: Option<Seq<u8>>) -> bool {
    (start == key || lex_lt(start, key)) && match end {
        Some(end) => lex_lt(key, end),
        None => true,
    }
}

pub open spec fn keys_in<V>(
    map: Map<Seq<u8>, V>,
    start: Seq<u8>,
    end: Option<Seq<u8>>,
) -> Set<Seq<u8>> {
    map.dom().filter(|key: Seq<u8>| key_in(key, start, end))
}

pub open spec fn end_view(end: Option<&[u8]>) -> Option<Seq<u8>> {
    match end {
        Some(bound) => Some(bound@),
        None => None,
    }
}

#[inline]
pub(crate) fn key_bytes(key: &Arc<[u8]>) -> (result: &[u8])
    ensures result@ == key_view(key),
{
    key
}

#[inline]
pub(crate) fn share_key(key: &Arc<[u8]>) -> (result: Arc<[u8]>)
    ensures key_view(&result) == key_view(key),
{
    Arc::clone(key)
}

// Arc::from copies the slice into an immutable allocation.
#[verifier::external_body]
#[inline]
pub(crate) fn own_key(bytes: &[u8]) -> (result: Arc<[u8]>)
    ensures key_view(&result) == bytes@,
{
    Arc::from(bytes)
}

proof fn agreed_prefix(a: Seq<u8>, b: Seq<u8>, len: int)
    requires
        0 <= len <= a.len(),
        len <= b.len(),
        forall|i: int| #![trigger a[i], b[i]] 0 <= i < len ==> a[i] == b[i],
    ensures a.take(len) == b.take(len),
{
    assert(a.take(len) =~= b.take(len));
}

// An end marker below every byte makes the proper-prefix and differing-byte
// cases use the same first-difference argument.
spec fn digit(bytes: Seq<u8>, i: int) -> int {
    if 0 <= i < bytes.len() { bytes[i] as int + 1 } else { 0 }
}

spec fn lesser_at(a: Seq<u8>, b: Seq<u8>, at: int) -> bool {
    0 <= at && digit(a, at) < digit(b, at)
        && forall|i: int| #![trigger digit(a, i), digit(b, i)]
            0 <= i < at ==> digit(a, i) == digit(b, i)
}

proof fn first_lesser(a: Seq<u8>, b: Seq<u8>) -> (at: int)
    requires lex_lt(a, b),
    ensures lesser_at(a, b, at),
{
    let at = if a.len() < b.len() && b.take(a.len() as int) == a {
        a.len() as int
    } else {
        choose|i: int| #![trigger a[i], b[i]]
            0 <= i < a.len() && i < b.len() && a.take(i) == b.take(i) && a[i] < b[i]
    };
    assert forall|i: int| #![trigger digit(a, i), digit(b, i)]
        0 <= i < at implies digit(a, i) == digit(b, i) by {
        if at == a.len() {
            assert(a[i] == b.take(at)[i]);
        } else {
            assert(a.take(at)[i] == b.take(at)[i]);
        }
    };
    at
}

proof fn lesser_witness(a: Seq<u8>, b: Seq<u8>, at: int)
    requires lesser_at(a, b, at),
    ensures lex_lt(a, b),
{
    assert(digit(a, at) >= 0);
    assert(at < b.len());
    if at >= a.len() {
        if at > a.len() {
            assert(digit(a, a.len() as int) == digit(b, a.len() as int));
            assert(false);
        }
        assert(at == a.len());
    }
    assert forall|i: int| #![trigger a[i], b[i]]
        0 <= i < at implies a[i] == b[i] by {
        assert(digit(a, i) == digit(b, i));
    };
    agreed_prefix(a, b, at);
    if at == a.len() {
        assert(a.take(at) =~= a);
    }
}

pub proof fn lex_irreflexive(a: Seq<u8>)
    ensures !lex_lt(a, a),
{
}

pub proof fn lex_asymmetric(a: Seq<u8>, b: Seq<u8>)
    requires lex_lt(a, b),
    ensures !lex_lt(b, a),
{
    if lex_lt(b, a) {
        let i = first_lesser(a, b);
        let j = first_lesser(b, a);
        if i < j {
            assert(digit(b, i) == digit(a, i));
        } else if j < i {
            assert(digit(a, j) == digit(b, j));
        }
        assert(false);
    }
}

pub proof fn lex_transitive(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires lex_lt(a, b), lex_lt(b, c),
    ensures lex_lt(a, c),
{
    let i = first_lesser(a, b);
    let j = first_lesser(b, c);
    let at = if i <= j { i } else { j };
    if i < j {
        assert(digit(b, i) == digit(c, i));
    } else if j < i {
        assert(digit(a, j) == digit(b, j));
    }
    assert forall|k: int| #![trigger digit(a, k), digit(c, k)]
        0 <= k < at implies digit(a, k) == digit(c, k) by {
        assert(digit(a, k) == digit(b, k));
        assert(digit(b, k) == digit(c, k));
    };
    lesser_witness(a, c, at);
}

pub proof fn reversed_keys_empty<V>(map: Map<Seq<u8>, V>, start: Seq<u8>, end: Seq<u8>)
    requires !lex_lt(start, end),
    ensures keys_in(map, start, Some(end)).is_empty(),
{
    let keys = keys_in(map, start, Some(end));
    assert forall|key: Seq<u8>| #[trigger] keys.contains(key) implies false by {
        assert(key_in(key, start, Some(end)));
        if key != start {
            lex_transitive(start, key, end);
        }
    };
    assert(keys =~= Set::<Seq<u8>>::empty());
}

proof fn excludes_lesser(a: Seq<u8>, b: Seq<u8>, at: int)
    requires
        0 <= at < a.len(),
        at < b.len(),
        a[at] > b[at],
        forall|i: int| #![trigger a[i], b[i]] 0 <= i < at ==> a[i] == b[i],
    ensures !lex_lt(a, b),
{
    if a.len() < b.len() && b.take(a.len() as int) == a {
        assert(a[at] == b[at]);
    }
    assert forall|i: int| #![trigger a[i], b[i]]
        0 <= i < a.len() && i < b.len() && a.take(i) == b.take(i) implies a[i] >= b[i] by {
        if at < i {
            assert(a[at] == a.take(i)[at]);
            assert(b[at] == b.take(i)[at]);
            assert(false);
        }
    };
}

pub(crate) fn bytes_lt(a: &[u8], b: &[u8]) -> (result: bool)
    ensures result == lex_lt(a@, b@),
{
    let mut i = 0;
    while i < a.len() && i < b.len()
        invariant
            i <= a.len(),
            i <= b.len(),
            forall|j: int| #![trigger a@[j], b@[j]] 0 <= j < i ==> a@[j] == b@[j],
        decreases a.len() - i,
    {
        if a[i] < b[i] {
            proof { agreed_prefix(a@, b@, i as int); }
            return true;
        }
        if a[i] > b[i] {
            proof { excludes_lesser(a@, b@, i as int); }
            return false;
        }
        i += 1;
    }
    proof {
        if a.len() < b.len() {
            assert(i == a.len());
            agreed_prefix(a@, b@, i as int);
            assert(a@.take(i as int) =~= a@);
        } else {
            assert(i == b.len());
            assert forall|j: int| #![trigger a@[j], b@[j]]
                0 <= j < a@.len() && j < b@.len() implies a@[j] == b@[j] by {};
        }
    }
    a.len() < b.len()
}

pub(crate) struct ByteIndex<V> {
    inner: BTreeMap<Arc<[u8]>, V>,
}

impl<V> View for ByteIndex<V> {
    type V = Map<Seq<u8>, V>;

    closed spec fn view(&self) -> Self::V {
        // The standard map stores at most one key for each byte sequence.
        // The adapter contracts expose the contents without revealing which
        // Arc represents that sequence.
        let map = self.inner@;
        Map::new(
            map.dom().map(|key: Arc<[u8]>| key_view(&key)),
            |bytes: Seq<u8>| {
                let key = choose|key: Arc<[u8]>|
                    map.contains_key(key) && #[trigger] key_view(&key) == bytes;
                map[key]
            },
        )
    }
}

impl<V> ByteIndex<V> {
    #[inline]
    pub(crate) fn new() -> (result: Self)
        ensures result@ == Map::<Seq<u8>, V>::empty(),
    {
        Self { inner: BTreeMap::new() }
    }

    #[verifier::external_body]
    #[inline]
    pub(crate) fn get<'a>(&'a self, key: &[u8]) -> (result: Option<(&'a Arc<[u8]>, &'a V)>)
        ensures match result {
            Some((stored_key, value)) =>
                key_view(stored_key) == key@ && self@.contains_key(key@) && *value == self@[key@],
            None => !self@.contains_key(key@),
        },
    {
        self.inner.get_key_value(key)
    }

    #[verifier::external_body]
    #[inline]
    pub(crate) fn insert(&mut self, key: Arc<[u8]>, value: V)
        ensures
            final(self)@ == old(self)@.insert(key_view(&key), value),
    {
        self.inner.insert(key, value);
    }

    #[verifier::external_body]
    #[inline]
    pub(crate) fn remove(&mut self, key: &[u8])
        ensures
            final(self)@ == old(self)@.remove(key@),
    {
        self.inner.remove(key);
    }

    // Only seek valid intervals; application code handles empty intervals.
    #[verifier::external_body]
    #[inline]
    pub(crate) fn range<'a>(&'a self, start: &[u8], end: Option<&[u8]>) -> (result: ByteRange<'a, V>)
        requires end matches Some(upper) ==> lex_lt(start@, upper@),
        ensures
            result@.map_values(|pair: (Seq<u8>, V)| pair.0).to_set()
                == keys_in(self@, start@, end_view(end)),
            forall|i: int| 0 <= i < result@.len() ==> {
                let pair = #[trigger] result@[i];
                &&& self@.contains_key(pair.0)
                &&& pair.1 == self@[pair.0]
            },
            forall|i: int, j: int| #![trigger result@[i], result@[j]]
                0 <= i < j < result@.len() ==> lex_lt(result@[i].0, result@[j].0),
    {
        let upper = match end {
            Some(upper) => Excluded(upper),
            None => Unbounded,
        };
        ByteRange {
            inner: self.inner.range::<[u8], _>((Included(start), upper)),
        }
    }
}

#[verifier::external_body] // The pinned vstd has no btree_map::Range type specification.
#[verifier::reject_recursive_types(V)]
pub(crate) struct ByteRange<'a, V> {
    inner: btree_map::Range<'a, Arc<[u8]>, V>,
}

impl<'a, V> View for ByteRange<'a, V> {
    type V = Seq<(Seq<u8>, V)>;

    uninterp spec fn view(&self) -> Self::V;
}

impl<'a, V> ByteRange<'a, V> {
    #[verifier::external_body]
    #[inline]
    pub(crate) fn next(&mut self) -> (result: Option<(&'a Arc<[u8]>, &'a V)>)
        ensures match result {
            Some((key, value)) => old(self)@.len() > 0
                && (key_view(key), *value) == old(self)@[0]
                && final(self)@ == old(self)@.skip(1),
            None => old(self)@.len() == 0 && final(self)@ == old(self)@,
        },
    {
        self.inner.next()
    }
}

} // verus!

#[cfg(test)]
impl<V> ByteIndex<V> {
    pub(crate) fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.inner.get_mut(key)
    }
}
