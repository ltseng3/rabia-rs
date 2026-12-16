//! Executable byte-keyed state transition used by the TCP application owner.
use crate::payload::SharedPayload;
use std::collections::BTreeMap;
use vstd::{prelude::*, slice::slice_subrange};

verus! {

#[derive(Debug)]
pub(crate) enum Blob {
    InlineKey([u8; 4]),
    InlineValue([u8; 8]),
    Shared { body: SharedPayload, start: usize, end: usize },
}

impl Blob {
    pub closed spec fn model(&self) -> Seq<u8> {
        match self {
            Blob::InlineKey(key) => key@,
            Blob::InlineValue(value) => value@,
            Blob::Shared { body, start, end } =>
                if *start <= *end && *end <= body.view().len() {
                    body.view().subrange(*start as int, *end as int)
                } else { Seq::empty() },
        }
    }

    pub(crate) fn from_body(body: &SharedPayload, start: usize, end: usize) -> (r: Option<Self>)
        ensures match r {
            Some(span) => start <= end <= body.view().len()
                && span.model() == body.view().subrange(start as int, end as int),
            None => !(start <= end <= body.view().len()),
        }
    {
        if start > end || end > body.as_slice().len() { return None; }
        Some(Blob::Shared { body: body.share(), start, end })
    }

    pub(crate) fn bytes(&self) -> (r: &[u8])
        ensures r@ == self.model()
    {
        match self {
            Blob::InlineKey(key) => key.as_slice(),
            Blob::InlineValue(value) => value.as_slice(),
            Blob::Shared { body, start, end } => {
                let bytes = body.as_slice();
                if *start > *end || *end > bytes.len() { return &[]; }
                slice_subrange(bytes, *start, *end)
            },
        }
    }

    fn share(&self) -> (r: Blob)
        ensures r == *self
    {
        match self {
            Blob::InlineKey(key) => Blob::InlineKey(*key),
            Blob::InlineValue(value) => Blob::InlineValue(*value),
            Blob::Shared { body, start, end } => Blob::Shared {
                body: body.share(), start: *start, end: *end,
            },
        }
    }
}

pub open spec fn logical_value(value: Option<Blob>) -> Option<Seq<u8>> {
    match value { Some(bytes) => Some(bytes.model()), None => None }
}

fn same_key(a: &[u8], b: &[u8]) -> (result: bool)
    ensures result == (a@ == b@)
{
    if a.len() != b.len() { return false; }
    let mut i = 0;
    while i < a.len()
        invariant i <= a.len(), a.len() == b.len(),
            forall |j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases a.len() - i
    {
        if a[i] != b[i] { return false; }
        i += 1;
    }
    assert(a@ =~= b@);
    true
}

const OFFSET: u64 = 0xcbf29ce484222325;
const PRIME: u64 = 0x100000001b3;

spec fn step(hash: u64, byte: u8) -> u64 {
    vstd::wrapping::u64_specs::wrapping_mul(hash ^ byte as u64, PRIME)
}

spec fn key_hash(key: Seq<u8>) -> u64
    decreases key.len()
{
    if key.len() == 0 { OFFSET }
    else { step(key_hash(key.drop_last()), key.last()) }
}

fn fingerprint(key: &[u8]) -> (r: u64)
    ensures r == key_hash(key@)
{
    let mut hash = OFFSET;
    let mut i = 0;
    while i < key.len()
        invariant i <= key.len(), hash == key_hash(key@.take(i as int)),
        decreases key.len() - i
    {
        proof {
            let prefix = key@.take(i as int + 1);
            assert(prefix.drop_last() =~= key@.take(i as int));
            assert(prefix.last() == key@[i as int]);
            reveal_with_fuel(key_hash, 2);
            assert(key_hash(prefix) == step(hash, key@[i as int]));
        }
        hash = (hash ^ key[i] as u64).wrapping_mul(PRIME);
        i += 1;
    }
    assert(key@.take(i as int) =~= key@);
    hash
}

struct Entry {
    key: Blob,
    value: Option<Blob>,
}

fn share_value(value: &Option<Blob>) -> (r: Option<Blob>)
    ensures r == *value
{
    if let Some(value) = value { return Some(value.share()); }
    None
}

struct Bucket {
    entries: Vec<Entry>,
}

spec fn distinct(entries: Seq<Entry>) -> bool {
    forall|i:int,j:int| 0 <= i < entries.len() && 0 <= j < entries.len()
        && (#[trigger] entries[i]).key.model() == (#[trigger] entries[j]).key.model() ==> i == j
}

spec fn contains(entries: Seq<Entry>, key: Seq<u8>) -> bool {
    exists|i:int| 0 <= i < entries.len() && (#[trigger] entries[i]).key.model() == key
}

spec fn lookup(entries: Seq<Entry>, key: Seq<u8>) -> Option<Blob> {
    if contains(entries, key) {
        entries[choose|i:int| 0 <= i < entries.len() && (#[trigger] entries[i]).key.model() == key].value
    } else { None }
}

proof fn lookup_at(entries: Seq<Entry>, i: int)
    requires distinct(entries), 0 <= i < entries.len()
    ensures lookup(entries, entries[i].key.model()) == entries[i].value
{
    let key = entries[i].key.model();
    assert(contains(entries, key));
    let j = choose|j:int| 0 <= j < entries.len() && (#[trigger] entries[j]).key.model() == key;
    assert(i == j);
}

impl Bucket {
    spec fn view(&self) -> Seq<Entry> { self.entries@ }

    fn new() -> (b: Self)
        ensures b.view().len() == 0
    { Self { entries: Vec::new() } }

    fn index(&self, key: &[u8]) -> (r: Option<usize>)
        ensures match r {
            Some(i) => i < self.view().len() && self.view()[i as int].key.model() == key@,
            None => !contains(self.view(), key@),
        }
    {
        let mut i = 0;
        while i < self.entries.len()
            invariant i <= self.view().len(),
                forall|j:int| 0 <= j < i ==> (#[trigger] self.view()[j]).key.model() != key@,
            decreases self.entries.len() - i
        {
            if same_key(self.entries[i].key.bytes(), key) { return Some(i); }
            i += 1;
        }
        None
    }

    fn read(&self, key: &[u8]) -> (r: Option<Blob>)
        requires distinct(self.view())
        ensures r == lookup(self.view(), key@)
    {
        if let Some(i) = self.index(key) {
            proof { lookup_at(self.view(), i as int); }
            return share_value(&self.entries[i].value);
        }
        None
    }

    fn write(&mut self, key: Blob, value: Option<Blob>) -> (r: Option<Blob>)
        requires distinct(old(self).view())
        ensures distinct(final(self).view()), r == lookup(old(self).view(), key.model()),
            forall|other: Seq<u8>| #[trigger] lookup(final(self).view(), other) ==
                if other == key.model() { value } else { lookup(old(self).view(), other) },
    {
        let ghost before = self.view();
        let ghost target = key.model();
        let index = self.index(key.bytes());
        let previous = match index {
            Some(i) => {
                let prev = share_value(&self.entries[i].value);
                proof { lookup_at(before, i as int); }
                self.entries[i] = Entry { key, value };
                prev
            },
            None => {
                self.entries.push(Entry { key, value });
                None
            },
        };
        proof {
            let after = self.view();
            let pos = match index { Some(i) => i as int, None => before.len() as int };
            assert(0 <= pos < after.len());
            assert(after[pos].key.model() == target);
            assert forall|i:int| 0 <= i < after.len() && i != pos
                implies i < before.len() && #[trigger] after[i] == before[i] by {};
            assert forall|i:int| 0 <= i < before.len() && i != pos
                implies i < after.len() && #[trigger] before[i] == after[i] by {};
            assert forall|i:int| 0 <= i < after.len() && i != pos
                implies (#[trigger] after[i]).key.model() != target by {
                if (after[i]).key.model() == target {
                    match index {
                        Some(p) => { assert(before[p as int].key.model() == target); assert(i == p); },
                        None => { assert(contains(before, target)); },
                    }
                    assert(false);
                }
            }
            assert forall|i:int,j:int| 0 <= i < after.len() && 0 <= j < after.len()
                && (#[trigger] after[i]).key.model() == (#[trigger] after[j]).key.model()
                implies i == j by {
                if i != pos && j != pos { assert(before[i].key.model() == before[j].key.model()); }
            }
            assert(distinct(after));
            lookup_at(after, pos);
            assert forall|other: Seq<u8>| #[trigger] lookup(after, other) ==
                if other == target { value } else { lookup(before, other) } by {
                if other != target {
                    if contains(before, other) {
                        let j = choose|j:int| 0 <= j < before.len() && (#[trigger] before[j]).key.model() == other;
                        assert(j != pos);
                        lookup_at(before, j);
                        lookup_at(after, j);
                    } else if contains(after, other) {
                        let j = choose|j:int| 0 <= j < after.len() && (#[trigger] after[j]).key.model() == other;
                        assert(j != pos);
                        assert(before[j].key.model() == other);
                        assert(contains(before, other));
                    }
                }
            }
        }
        previous
    }
}

/// The ordered numeric index selects candidates only. Full bytes decide key
/// identity even when two keys have the same fingerprint.
pub(crate) struct BinaryStore {
    buckets: BTreeMap<u64, Bucket>,
}

spec fn indexed_lookup(buckets: Map<u64, Bucket>, key: Seq<u8>) -> Option<Blob> {
    let slot = key_hash(key);
    if buckets.contains_key(slot) {
        lookup(buckets[slot].view(), key)
    } else { None }
}

impl BinaryStore {
    pub closed spec fn valid(&self) -> bool {
        forall|slot:u64| #[trigger] self.buckets@.contains_key(slot) ==>
            distinct(self.buckets@[slot].view())
    }

    pub closed spec fn value_at(&self, key: Seq<u8>) -> Option<Seq<u8>> {
        logical_value(indexed_lookup(self.buckets@, key))
    }

    pub(crate) fn new() -> (r: Self)
        ensures r.valid(), forall|key:Seq<u8>| #[trigger] r.value_at(key).is_none()
    { Self { buckets: BTreeMap::new() } }

    pub(crate) fn get(&self, key: &Blob) -> (r: Option<Blob>)
        requires self.valid()
        ensures logical_value(r) == self.value_at(key.model())
    {
        let bytes = key.bytes();
        let slot = fingerprint(bytes);
        if let Some(bucket) = self.buckets.get(&slot) {
            return bucket.read(bytes);
        }
        None
    }

    pub(crate) fn write(&mut self, key: Blob, value: Option<Blob>) -> (r: Option<Blob>)
        requires old(self).valid()
        ensures final(self).valid(),
            logical_value(r) == old(self).value_at(key.model()),
            forall|other:Seq<u8>| #[trigger] final(self).value_at(other) ==
                if other == key.model() { logical_value(value) } else { old(self).value_at(other) },
    {
        let ghost before = self.buckets@;
        let ghost target = key.model();
        let slot = fingerprint(key.bytes());
        let (previous, Ghost(old_bucket), Ghost(new_bucket)) = match self.buckets.get_mut(&slot) {
            Some(bucket) => {
                let ghost old_bucket = bucket.view();
                let previous = bucket.write(key, value);
                (previous, Ghost(old_bucket), Ghost(*bucket))
            },
            None => {
                if value.is_none() {
                    proof {
                        assert forall|other:Seq<u8>| #[trigger] self.value_at(other) ==
                            if other == target { logical_value(value) }
                            else { logical_value(indexed_lookup(before, other)) } by {};
                    }
                    return None;
                }
                let mut bucket = Bucket::new();
                let ghost old_bucket = bucket.view();
                let previous = bucket.write(key, value);
                let ghost new_bucket = bucket;
                let _old = self.buckets.insert(slot, bucket);
                (previous, Ghost(old_bucket), Ghost(new_bucket))
            },
        };
        proof {
            assert(self.buckets@ =~= before.insert(slot, new_bucket));
            assert forall|i:u64| #[trigger] self.buckets@.contains_key(i)
                implies distinct(self.buckets@[i].view()) by {};
            assert forall|other:Seq<u8>| #[trigger] self.value_at(other) ==
                if other == target { logical_value(value) }
                else { logical_value(indexed_lookup(before, other)) } by {
                if key_hash(other) == slot {
                    assert(self.buckets@[slot].view() == new_bucket.view());
                    assert(lookup(new_bucket.view(), other) ==
                        if other == target { value } else { lookup(old_bucket, other) });
                }
            }
        }
        previous
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compare_full_content_inside_a_single_candidate_bucket() {
        let first = SharedPayload::from_vec(vec![99, 0, 255, 0], 4).unwrap();
        let duplicate = SharedPayload::from_vec(vec![0, 255, 222], 3).unwrap();
        let key = Blob::from_body(&first, 1, 3).unwrap();
        let same_bytes = || Blob::from_body(&duplicate, 0, 2).unwrap();
        let mut bucket = Bucket::new();
        assert!(bucket.write(key, Some(Blob::InlineValue([8; 8]))).is_none());
        let prefix = Blob::from_body(&duplicate, 0, 1).unwrap();
        let empty = Blob::from_body(&duplicate, 0, 0).unwrap();
        assert!(bucket.write(prefix, Some(empty)).is_none());
        let old = bucket.write(same_bytes(), None).unwrap();
        assert_eq!(old.bytes(), [8; 8]);
        assert!(bucket.read(same_bytes().bytes()).is_none());
        assert_eq!(bucket.read(&[0]).unwrap().bytes(), &[] as &[u8]);
    }
}
