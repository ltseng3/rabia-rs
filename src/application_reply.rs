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

} // verus!
