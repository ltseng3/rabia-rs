//! Global application cursor and installed-batch replay tracking.
use crate::Slot;
use crate::application_slot::{SlotError, next_slot};
use crate::batch::BatchId;
use std::collections::BTreeSet;

pub(crate) enum Install {
    Empty,
    Replay,
    Execute(BatchId),
}

#[derive(Default)]
pub(crate) struct ApplicationOrder {
    next: u64,
    applied_batches: BTreeSet<BatchId>,
}

impl ApplicationOrder {
    pub(crate) fn next(&self) -> u64 {
        self.next
    }

    pub(crate) fn install(
        &mut self,
        slot: Slot,
        batch: Option<BatchId>,
        empty: bool,
    ) -> Result<Install, SlotError> {
        let next = next_slot(self.next, slot.0, batch.is_some(), empty)?;
        let install = match batch {
            None => Install::Empty,
            Some(batch) if self.applied_batches.insert(batch) => Install::Execute(batch),
            Some(_) => Install::Replay,
        };
        self.next = next;
        Ok(install)
    }
}
