//! Shared identity for a consensus batch and its replay key.
use crate::kv::RequestId;
use vstd::prelude::*;

verus! {

pub(crate) type OrderKey = ((u64, u16), (u64, u64));

/// Sequence comes first to preserve the lane's proposal ordering.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct BatchId {
    pub(crate) sequence: u64,
    pub(crate) proxy: u16,
    pub(crate) incarnation: RequestId,
}

impl BatchId {
    pub(crate) open spec fn replay_key(&self) -> OrderKey {
        ((self.sequence, self.proxy), (self.incarnation.client, self.incarnation.sequence))
    }

    pub(crate) fn order_key(&self) -> (key: OrderKey)
        ensures key == self.replay_key(),
    {
        ((self.sequence, self.proxy), (self.incarnation.client, self.incarnation.sequence))
    }
}

pub(crate) proof fn replay_key_injective(a: BatchId, b: BatchId)
    ensures a.replay_key() == b.replay_key() <==> a == b,
{
}

} // verus!
