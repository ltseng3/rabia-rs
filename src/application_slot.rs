//! Shared slot admission for the serving owner and ordered V16b candidate.
use vstd::prelude::*;

verus! {

pub const GLOBAL_LOG_LIMIT: u64 = 1_000_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SlotError {
    OutOfOrder,
    BatchKind,
}

pub(crate) fn next_slot(
    next: u64,
    slot: u64,
    has_batch: bool,
    empty: bool,
) -> (result: Result<u64, SlotError>)
    ensures
        match result {
            Ok(after) => slot == next && slot < GLOBAL_LOG_LIMIT
                && has_batch != empty && after as int == next as int + 1,
            Err(SlotError::OutOfOrder) => slot != next || slot >= GLOBAL_LOG_LIMIT,
            Err(SlotError::BatchKind) => slot == next && slot < GLOBAL_LOG_LIMIT
                && has_batch == empty,
        },
{
    if slot != next || slot >= GLOBAL_LOG_LIMIT {
        return Err(SlotError::OutOfOrder);
    }
    if has_batch == empty {
        return Err(SlotError::BatchKind);
    }
    Ok(slot + 1)
}

} // verus!
