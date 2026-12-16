#![feature(btree_cursors)]
// Primitive-key bounded scan prototype. No new library assumptions.
use std::collections::BTreeMap;
use std::ops::Bound::Included;
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::btree::*;

verus! {

pub open spec fn in_range(k: u64, lo: u64, hi: u64) -> bool {
    lo <= k && k < hi
}

pub fn scan(map: &mut BTreeMap<u64, u64>, lo: u64, hi: u64)
    -> (out: Vec<(u64, u64)>)
    ensures
        final(map)@ == old(map)@,
        forall|i: int| 0 <= i < out@.len() ==> {
            let item = #[trigger] out@[i];
            &&& in_range(item.0, lo, hi)
            &&& old(map)@.contains_key(item.0)
            &&& old(map)@[item.0] == item.1
        },
        forall|i: int, j: int| 0 <= i < j < out@.len()
            ==> (#[trigger] out@[i]).0 < (#[trigger] out@[j]).0,
        forall|k: u64| old(map)@.contains_key(k) && in_range(k, lo, hi)
            ==> out@.contains((k, old(map)@[k])),
{
    let mut out = Vec::new();
    if lo >= hi {
        return out;
    }
    let ghost original = map@;
    {
        let mut cursor = map.lower_bound_mut(Included(&lo));
        let ghost keys = cursor@.keys;
        let ghost start = cursor@.position;
        proof {
            assert forall|i: int| 0 <= i < start implies keys[i] < lo by {
                assert(before_lower_bound(keys[i], Included(&lo)));
            };
            assert forall|i: int| start <= i < keys.len() implies lo <= keys[i] by {
                assert(!before_lower_bound(keys[i], Included(&lo)));
            };
            assert forall|i: int, j: int| 0 <= i < j < keys.len()
                implies keys[i] < keys[j] by {
                assert(<u64 as vstd::std_specs::cmp::OrdSpec>::cmp_spec(
                    &keys[i], &keys[j],
                ) is Less);
            };
        }
        loop
            invariant_except_break
                out@.len() == cursor@.position - start,
            invariant
                cursor@.wf(),
                cursor@.map == original,
                after_borrow(map)@ == cursor.final_map(),
                cursor@.keys == keys,
                0 <= start <= cursor@.position <= keys.len(),
                keys.to_set() == original.dom(),
                forall|i: int| 0 <= i < start ==> keys[i] < lo,
                forall|i: int| start <= i < keys.len() ==> lo <= keys[i],
                forall|i: int, j: int| 0 <= i < j < keys.len()
                    ==> keys[i] < keys[j],
                forall|i: int| 0 <= i < out@.len() ==> {
                    let item = #[trigger] out@[i];
                    &&& item.0 == keys[start + i]
                    &&& in_range(item.0, lo, hi)
                    &&& original.contains_key(item.0)
                    &&& original[item.0] == item.1
                },
            ensures
                forall|k: u64| original.contains_key(k) && in_range(k, lo, hi)
                    ==> out@.contains((k, original[k])),
                forall|i: int, j: int| 0 <= i < j < out@.len()
                    ==> (#[trigger] out@[i]).0 < (#[trigger] out@[j]).0,
            decreases keys.len() - cursor@.position,
        {
            let ghost pos = cursor@.position;
            let item = match cursor.next() {
                Some((key, value)) => Some((*key, *value)),
                None => None,
            };
            match item {
                Some((key, value)) => {
                    assert(key == keys[pos]);
                    assert(original.contains_key(key));
                    assert(value == original[key]);
                    assert(cursor@.map =~= original);
                    if key >= hi {
                        assert forall|i: int| pos <= i < keys.len()
                            implies hi <= keys[i] by {
                            if i != pos { assert(keys[pos] < keys[i]); }
                        };
                        assert forall|k: u64| original.contains_key(k) && in_range(k, lo, hi)
                            implies out@.contains((k, original[k])) by {
                            assert(keys.to_set().contains(k));
                            assert(keys.contains(k));
                            let i = choose|i: int| 0 <= i < keys.len() && keys[i] == k;
                            assert(start <= i < pos);
                            assert(out@[i-start] == (k, original[k]));
                        };
                        assert forall|i: int,j: int| 0 <= i < j < out@.len()
                            implies (#[trigger] out@[i]).0 < (#[trigger] out@[j]).0 by {
                            assert(keys[start+i] < keys[start+j]);
                        };
                        break;
                    }
                    assert(lo <= key);
                    out.push((key, value));
                }
                None => {
                    assert(pos == keys.len());
                    assert forall|k: u64| original.contains_key(k) && in_range(k, lo, hi)
                        implies out@.contains((k, original[k])) by {
                        assert(keys.to_set().contains(k));
                        assert(keys.contains(k));
                        let i = choose|i: int| 0 <= i < keys.len() && keys[i] == k;
                        assert(start <= i < pos);
                        assert(out@[i-start] == (k, original[k]));
                    };
                    assert forall|i: int,j: int| 0 <= i < j < out@.len()
                        implies (#[trigger] out@[i]).0 < (#[trigger] out@[j]).0 by {
                        assert(keys[start+i] < keys[start+j]);
                    };
                    break;
                }
            }
        }
        proof {
            assert(has_resolved(cursor));
            assert(cursor.final_map() == cursor@.map);
            assert(after_borrow(map)@ == original);
        }
    }
    assert(map@ == original);
    out
}
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exhaustive_small_intervals() {
        let mut map = BTreeMap::from([(0, 10), (2, 12), (4, 14), (7, 17), (u64::MAX, 99)]);
        let before = map.clone();
        for lo in [0, 1, 2, 3, 4, 7, 8, u64::MAX] {
            for hi in [0, 1, 2, 3, 4, 7, 8, u64::MAX] {
                let expected: Vec<_> = before.iter().filter(|(k, _)| lo <= **k && **k < hi)
                    .map(|(k, v)| (*k, *v)).collect();
                assert_eq!(scan(&mut map, lo, hi), expected);
                assert_eq!(map, before);
            }
        }
    }
}
