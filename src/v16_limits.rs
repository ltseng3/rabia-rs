//! Deterministic byte accounting and counter arithmetic for the V16 application.
use vstd::prelude::*;

verus! {

/// Charge key and value bytes and three eight-byte revision/version fields.
/// The limit applies to the logical sum, independent of allocation capacity.
pub(crate) fn charge_entry(
    used: usize,
    key_len: usize,
    value_len: usize,
    limit: usize,
) -> (result: Option<usize>)
    ensures
        match result {
            Some(bytes) => bytes as int == used as int + key_len as int + value_len as int + 24
                && bytes <= limit,
            None => used as int + key_len as int + value_len as int + 24 > limit as int,
        },
{
    let bytes = used.checked_add(key_len)?.checked_add(value_len)?.checked_add(24)?;
    if bytes <= limit { Some(bytes) } else { None }
}

/// Checked increment for a nonnegative signed revision or version counter.
pub(crate) fn next_counter(counter: i64) -> (result: Option<i64>)
    ensures
        match result {
            Some(next) => 0 <= counter < i64::MAX && next as int == counter as int + 1,
            None => counter < 0 || counter == i64::MAX,
        },
{
    if counter < 0 { return None; }
    counter.checked_add(1)
}

} // verus!
