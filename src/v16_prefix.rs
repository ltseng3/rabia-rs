//! Byte prefixes normalized to inclusive-start, exclusive-end intervals.
#![allow(unexpected_cfgs)] // Verus-only imports refer to erased proof functions.
#[cfg(verus_keep_ghost)]
use crate::v16_index::{key_in, lex_asymmetric, lex_irreflexive, lex_lt};
use vstd::prelude::*;
use vstd::slice::{slice_subrange, slice_to_vec};

verus! {

pub open spec fn starts_with(key: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= key.len() && key.take(prefix.len() as int) == prefix
}

pub open spec fn upper_view(end: Option<Vec<u8>>) -> Option<Seq<u8>> {
    match end {
        Some(bytes) => Some(bytes@),
        None => None,
    }
}

pub open spec fn successor_at(prefix: Seq<u8>, upper: Seq<u8>, last: int) -> bool {
    &&& 0 <= last < prefix.len()
    &&& prefix[last] < 255
    &&& upper == prefix.take(last).push((prefix[last] + 1) as u8)
    &&& forall|j: int| last < j < prefix.len() ==> #[trigger] prefix[j] == 255
}

proof fn prefix_orders(key: Seq<u8>, prefix: Seq<u8>)
    requires starts_with(key, prefix),
    ensures prefix == key || lex_lt(prefix, key),
{
    if prefix.len() == key.len() {
        assert(key.take(prefix.len() as int) =~= key);
    }
}

proof fn different_after_prefix(key: Seq<u8>, prefix: Seq<u8>) -> (i: int)
    requires
        prefix == key || lex_lt(prefix, key),
        !starts_with(key, prefix),
    ensures
        0 <= i < prefix.len(),
        i < key.len(),
        prefix.take(i) == key.take(i),
        prefix[i] < key[i],
{
    if prefix == key {
        assert(key.take(prefix.len() as int) =~= key);
        assert(false);
    }
    choose|i: int| #![trigger prefix[i], key[i]]
        0 <= i < prefix.len() && i < key.len()
            && prefix.take(i) == key.take(i) && prefix[i] < key[i]
}

proof fn unbounded_prefix(key: Seq<u8>, prefix: Seq<u8>)
    requires forall|i: int| 0 <= i < prefix.len() ==> #[trigger] prefix[i] == 255,
    ensures starts_with(key, prefix) == key_in(key, prefix, None),
{
    if starts_with(key, prefix) {
        prefix_orders(key, prefix);
    } else if key_in(key, prefix, None) {
        let i = different_after_prefix(key, prefix);
        assert(prefix[i] == 255);
        assert(false);
    }
}

proof fn bounded_prefix(key: Seq<u8>, prefix: Seq<u8>, upper: Seq<u8>, last: int)
    requires successor_at(prefix, upper, last),
    ensures starts_with(key, prefix) == key_in(key, prefix, Some(upper)),
{
    assert(upper.len() == last + 1);
    assert(upper.take(last) =~= prefix.take(last));
    assert(upper[last] == (prefix[last] + 1) as u8);
    if starts_with(key, prefix) {
        prefix_orders(key, prefix);
        assert(key[last] == prefix[last]);
        assert(key.take(last) =~= upper.take(last));
        assert(key[last] < upper[last]);
        assert(lex_lt(key, upper));
    } else if key_in(key, prefix, Some(upper)) {
        let i = different_after_prefix(key, prefix);
        assert(i <= last) by {
            if i > last {
                assert(prefix[i] == 255);
            }
        };
        if i < last {
            assert(upper[i] == prefix[i]);
            assert(upper.take(i) =~= key.take(i));
            assert(lex_lt(upper, key));
            lex_asymmetric(upper, key);
        } else {
            assert(i == last);
            assert(upper[i] <= key[i]);
            assert(upper.take(i) =~= key.take(i));
            if upper[i] < key[i] {
                assert(lex_lt(upper, key));
                lex_asymmetric(upper, key);
            } else {
                assert(key.take(upper.len() as int) =~= upper);
                prefix_orders(key, upper);
                if upper == key {
                    lex_irreflexive(key);
                } else {
                    lex_asymmetric(upper, key);
                }
            }
        }
        assert(false);
    }
}

/// Find the least upper bound after all keys beginning with this prefix.
pub(crate) fn prefix_end(prefix: &[u8]) -> (result: Option<Vec<u8>>)
    ensures
        result matches Some(upper) ==> lex_lt(prefix@, upper@),
        result matches Some(upper) ==> exists|last: int| successor_at(prefix@, upper@, last),
        result.is_none() <==> forall|i: int| 0 <= i < prefix@.len() ==> #[trigger] prefix@[i] == 255,
        forall|key: Seq<u8>|
            #![trigger starts_with(key, prefix@)]
            #![trigger key_in(key, prefix@, upper_view(result))]
            starts_with(key, prefix@) == key_in(key, prefix@, upper_view(result)),
{
    let mut end_len = prefix.len();
    while end_len > 0
        invariant
            end_len <= prefix.len(),
            forall|j: int| end_len <= j < prefix@.len() ==> #[trigger] prefix@[j] == 255,
        decreases end_len,
    {
        let last = end_len - 1;
        let byte = prefix[last];
        if byte != u8::MAX {
            let mut upper = slice_to_vec(slice_subrange(prefix, 0, end_len));
            upper[last] = byte + 1;
            proof {
                let p = prefix@;
                let upper_bytes = upper@;
                let pos = last as int;
                assert(upper_bytes =~= p.take(pos).push((p[pos] + 1) as u8));
                assert(successor_at(p, upper_bytes, pos));
                assert(upper_bytes.take(pos) =~= p.take(pos));
                assert(lex_lt(p, upper_bytes));
                assert forall|key: Seq<u8>| true
                    implies #[trigger] starts_with(key, p) == key_in(key, p, Some(upper_bytes)) by {
                    bounded_prefix(key, p, upper_bytes, pos);
                };
            }
            return Some(upper);
        }
        end_len = last;
    }
    proof {
        let p = prefix@;
        assert forall|key: Seq<u8>| true
            implies #[trigger] starts_with(key, p) == key_in(key, p, None) by {
            unbounded_prefix(key, p);
        };
    }
    None
}

} // verus!
