#![cfg_attr(not(verus_keep_ghost), feature(btree_cursors))]
// Isolated cursor control, not production application code.
use std::collections::BTreeMap;
use std::ops::Bound::Included;
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::btree::*;

verus! {
pub fn control() -> (result: Option<(u32, i32)>)
    ensures result == Some((3u32, 30i32))
{
    let mut map = BTreeMap::<u32, i32>::new();
    map.insert(1, 10);
    map.insert(3, 30);
    map.insert(5, 50);
    let mut cursor = map.lower_bound_mut(Included(&3));
    proof {
        let model = cursor@;
        assert(model.wf());
        assert(model.map.dom() == set![1u32, 3u32, 5u32]);
        assert forall|i, j| 0 <= i < j < model.keys.len()
            implies model.keys[i] < model.keys[j] by {
            assert(<u32 as vstd::std_specs::cmp::OrdSpec>::cmp_spec(
                &model.keys[i], &model.keys[j],
            ) is Less);
        }
        model.keys.unique_seq_to_set();
        assert(model.keys.len() == 3);
        assert(model.keys.to_set().contains(model.keys[0]));
        assert(model.keys.to_set().contains(model.keys[1]));
        assert(model.keys.to_set().contains(model.keys[2]));
        assert(model.keys =~= seq![1u32, 3u32, 5u32]);
        assert(before_lower_bound(1u32, Included(&3u32)));
        assert(!before_lower_bound(3u32, Included(&3u32)));
        assert(cursor@.position == 1);
    }
    match cursor.next() {
        Some((key, value)) => Some((*key, *value)),
        None => None,
    }
}
}
#[cfg(test)]
mod tests {
    #[test]
    fn actual_cursor() {
        assert_eq!(super::control(), Some((3, 30)));
    }
}
