//! Position-preserving reply pairing after the serving router selects a batch.
use std::{iter::Zip, vec::IntoIter};
use vstd::prelude::*;

verus! {

pub(crate) type ReplyPairs<W, R> = Zip<IntoIter<W>, IntoIter<R>>;

pub(crate) fn pair_replies<W, R>(waiters: Vec<W>, replies: Vec<R>) -> (out: Option<ReplyPairs<W, R>>)
    ensures match out {
        None => waiters@.len() != replies@.len(),
        Some(pairs) => {
            &&& waiters@.len() == replies@.len()
            &&& vstd::std_specs::iter::IteratorSpec::remaining(&pairs).len() == waiters@.len()
            &&& forall|i: int| 0 <= i < waiters@.len() ==>
                #[trigger] vstd::std_specs::iter::IteratorSpec::remaining(&pairs)[i] == (waiters@[i], replies@[i])
        },
    },
{
    if waiters.len() != replies.len() { return None; }
    let first = waiters.into_iter();
    let pairs = first.zip(replies);
    proof {
        vstd::std_specs::iter::zip_postcondition(first, replies, pairs);
    }
    Some(pairs)
}

// Iterate the flattened positions of independently admitted nonempty groups.
// The same executable cursor checks the planner and routes encoded results.
pub(crate) struct PositionCursor<'a> {
    counts: &'a [usize],
    group: usize,
    offset: usize,
}

impl<'a> PositionCursor<'a> {
    pub(crate) closed spec fn valid(&self) -> bool {
        &&& forall|i: int| 0 <= i < self.counts@.len() ==> #[trigger] self.counts@[i] > 0
        &&& self.group <= self.counts@.len()
        &&& if self.group == self.counts@.len() {
            self.offset == 0
        } else {
            self.offset < self.counts@[self.group as int]
        }
    }

    pub(crate) fn new(counts: &'a [usize]) -> (out: Option<Self>)
        ensures match out {
            Some(cursor) => cursor.valid() && cursor.counts@ == counts@
                && cursor.group == 0 && cursor.offset == 0,
            None => exists|i: int| 0 <= i < counts@.len() && #[trigger] counts@[i] == 0,
        },
    {
        let mut i = 0;
        while i < counts.len()
            invariant
                i <= counts.len(),
                forall|j: int| 0 <= j < i ==> #[trigger] counts@[j] > 0,
            decreases counts.len() - i,
        {
            if counts[i] == 0 {
                proof {
                    assert(counts@[i as int] == 0);
                    assert(exists|j: int| 0 <= j < counts@.len() && #[trigger] counts@[j] == 0);
                }
                return None;
            }
            i += 1;
        }
        proof {
            if counts@.len() > 0 { assert(counts@[0] > 0); }
        }
        Some(Self { counts, group: 0, offset: 0 })
    }

    pub(crate) closed spec fn step(before: &Self, after: &Self,
        result: Option<(usize, usize)>) -> bool {
        &&& after.valid()
        &&& before.counts@ == after.counts@
        &&& match result {
            None => before.group == before.counts@.len()
                && after.group == before.group && after.offset == before.offset,
            Some((group, offset)) => {
                &&& group == before.group && offset == before.offset
                &&& group < before.counts@.len()
                &&& if offset as int + 1 == before.counts@[group as int] {
                    after.group as int == group as int + 1 && after.offset == 0
                } else {
                    after.group == group && after.offset as int == offset as int + 1
                }
            },
        }
    }

    pub(crate) fn next_position(&mut self) -> (out: Option<(usize, usize)>)
        requires old(self).valid(),
        ensures Self::step(old(self), final(self), out),
    {
        if self.group == self.counts.len() { return None; }
        let position = (self.group, self.offset);
        self.offset += 1;
        if self.offset == self.counts[self.group] {
            self.group += 1;
            self.offset = 0;
        }
        Some(position)
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_positions_cross_group_boundaries_exactly_once() {
        assert!(PositionCursor::new(&[1, 0, 2]).is_none());
        let mut cursor = PositionCursor::new(&[1, 3, 2]).unwrap();
        for position in [(0, 0), (1, 0), (1, 1), (1, 2), (2, 0), (2, 1)] {
            assert_eq!(cursor.next_position(), Some(position));
        }
        assert_eq!(cursor.next_position(), None);
        assert_eq!(cursor.next_position(), None);
    }
}

