//! Global application cursor and installed-batch replay tracking.
use crate::application_slot::{SlotError, next_slot};
use crate::batch_id::{BatchId, OrderKey};
use std::collections::BTreeSet;
use vstd::prelude::*;

verus! {

pub(crate) enum Install {
    Empty,
    Replay,
    Execute(BatchId),
}

pub(crate) struct ApplicationOrder {
    next: u64,
    applied_batches: BTreeSet<OrderKey>,
}

impl ApplicationOrder {
    pub(crate) closed spec fn cursor(&self) -> u64 { self.next }

    pub(crate) closed spec fn seen(&self) -> Set<OrderKey> { self.applied_batches@ }

    pub(crate) fn new() -> (out: Self)
        ensures out.cursor() == 0, out.seen().is_empty(),
    {
        Self { next: 0, applied_batches: BTreeSet::new() }
    }

    pub(crate) fn next(&self) -> (out: u64)
        ensures out == self.cursor(),
    {
        self.next
    }

    pub(crate) fn install(
        &mut self,
        slot: u64,
        batch: Option<BatchId>,
        empty: bool,
    ) -> (out: Result<Install, SlotError>)
        ensures
            match out {
                Err(error) => {
                    &&& final(self).seen() == old(self).seen()
                    &&& final(self).cursor() == old(self).cursor()
                    &&& match error {
                        SlotError::OutOfOrder => slot != old(self).cursor() || slot >= crate::application_slot::GLOBAL_LOG_LIMIT,
                        SlotError::BatchKind => slot == old(self).cursor() && slot < crate::application_slot::GLOBAL_LOG_LIMIT
                            && batch.is_some() == empty,
                    }
                },
                Ok(install) => {
                    &&& slot == old(self).cursor()
                    &&& slot < crate::application_slot::GLOBAL_LOG_LIMIT
                    &&& final(self).cursor() as int == slot as int + 1
                    &&& batch.is_none() == empty
                    &&& match (install, batch) {
                        (Install::Empty, None) => final(self).seen() == old(self).seen(),
                        (Install::Replay, Some(id)) => old(self).seen().contains(id.replay_key())
                            && final(self).seen() == old(self).seen(),
                        (Install::Execute(execute), Some(id)) => execute == id
                            && !old(self).seen().contains(id.replay_key())
                            && final(self).seen() == old(self).seen().insert(id.replay_key()),
                        _ => false,
                    }
                },
            },
    {
        let next = next_slot(self.next, slot, batch.is_some(), empty)?;
        broadcast use vstd::laws_cmp::group_laws_cmp;
        let install = match batch {
            None => Install::Empty,
            Some(batch) if self.applied_batches.insert(batch.order_key()) => Install::Execute(batch),
            Some(_) => Install::Replay,
        };
        self.next = next;
        Ok(install)
    }
}

} // verus!

impl Default for ApplicationOrder {
    fn default() -> Self {
        Self::new()
    }
}
