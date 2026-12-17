//! Capacity reservations for immutable binary bodies, including retained history.
use crate::payload::{Payload, SharedPayload, fits_bytes};
use std::{
    collections::{HashMap, VecDeque, hash_map::RandomState},
    hash::BuildHasher,
    sync::{Arc, Mutex, Weak},
};

/// Charge the body capacity plus a fixed allowance for ownership and tracking.
pub(crate) const BODY_OVERHEAD: usize = 192;

pub(crate) struct BytePool {
    limit: usize,
    state: Mutex<State>,
    hash: RandomState,
    unique: bool,
}

#[derive(Default)]
struct State {
    charged: usize,
    live: HashMap<u64, Vec<Tracked>>,
    unique_live: VecDeque<Tracked>,
    sweep_visits: u64,
    sweep_released: u64,
    pressure_sweeps: u64,
    pressure_ns: u64,
}

struct Tracked {
    owner: Weak<Payload>,
    charge: usize,
}

impl State {
    fn matching(&self, hash: u64, bytes: &[u8]) -> Option<SharedPayload> {
        self.live.get(&hash)?.iter().find_map(|entry| {
            let owner = SharedPayload::upgrade(&entry.owner)?;
            (owner.as_slice() == bytes).then_some(owner)
        })
    }

    // Rotating bounded work, no hashing or scanning empty HashMap
    // buckets. The caller never visits a live record twice in one pass.
    fn sweep_unique(&mut self, maximum: usize) {
        let count = maximum.min(self.unique_live.len());
        self.sweep_visits = self.sweep_visits.saturating_add(count as u64);
        for _ in 0..count {
            let entry = self.unique_live.pop_front().unwrap();
            if entry.owner.strong_count() == 0 {
                self.charged -= entry.charge;
                self.sweep_released = self.sweep_released.saturating_add(entry.charge as u64);
            } else {
                self.unique_live.push_back(entry);
            }
        }
    }

    fn collect(&mut self) {
        let mut released = 0;
        self.live.retain(|_, bucket| {
            bucket.retain(|entry| {
                if entry.owner.strong_count() == 0 {
                    released += entry.charge;
                    false
                } else {
                    true
                }
            });
            !bucket.is_empty()
        });
        self.charged -= released;
    }
}

impl BytePool {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            state: Mutex::new(State::default()),
            hash: RandomState::new(),
            unique: false,
        })
    }

    /// Only for independent decoded value allocations, never body dedup.
    pub(crate) fn new_unique(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            state: Mutex::new(State::default()),
            hash: RandomState::new(),
            unique: true,
        })
    }

    /// Includes reservations and completed bodies awaiting collection.
    pub(crate) fn charged(&self) -> usize {
        self.state.lock().unwrap().charged
    }

    /// Opt-in diagnostic, not a reclamation pass. Count each tracked backing
    /// allocation once; an incomplete prefix is not a representative sample.
    fn snapshot(&self, max_tracked: usize) -> Option<(bool, usize, usize, usize, usize)> {
        let state = self.state.try_lock().ok()?;
        let mut entries = state
            .live
            .values()
            .flatten()
            .chain(state.unique_live.iter());
        let mut live = 0;
        let mut expired = 0;
        let mut visited = 0;
        for entry in entries.by_ref().take(max_tracked) {
            visited += 1;
            if entry.owner.strong_count() == 0 {
                expired += entry.charge;
            } else {
                live += entry.charge;
            }
        }
        let complete = entries.next().is_none();
        let charged = state.charged;
        Some((complete, visited, live, expired, charged))
    }

    pub(crate) fn report_snapshot(&self, pool: &str) {
        let unix_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let Some((complete, visited, live, expired, charged)) = self.snapshot(4096) else {
            eprintln!("rabia_v16_pool pool={pool} unix_ns={unix_ns} busy=1");
            return;
        };
        eprintln!(
            "rabia_v16_pool pool={pool} unix_ns={unix_ns} busy=0 complete={} visited={visited} live_charge_prefix={live} expired_charge_prefix={expired} charged={charged} unclassified_charge={}",
            u8::from(complete),
            charged - live - expired
        );
        if self.unique
            && let Ok(state) = self.state.try_lock()
        {
            let tracked = state.unique_live.len();
            let visits = state.sweep_visits;
            let released = state.sweep_released;
            let pressure = state.pressure_sweeps;
            let ns = state.pressure_ns;
            drop(state);
            eprintln!(
                "rabia_canonical_value_sweep unix_ns={unix_ns} tracked={tracked} visits={visits} released_bytes={released} pressure_sweeps={pressure} pressure_ns={ns}"
            );
        }
    }

    pub(crate) fn reserve(self: &Arc<Self>, capacity: usize) -> Option<Reservation> {
        let charge = capacity.checked_add(BODY_OVERHEAD)?;
        let mut state = self.state.lock().unwrap();
        if self.unique {
            // Constant normal-path work, including when the budget has
            // ample room. A complete fallback on pressure preserves the
            // previous reclamation opportunity before refusing admission.
            state.sweep_unique(8);
            if !fits_bytes(state.charged, charge, self.limit) {
                let started = std::time::Instant::now();
                let count = state.unique_live.len();
                state.sweep_unique(count);
                state.pressure_sweeps = state.pressure_sweeps.saturating_add(1);
                state.pressure_ns = state
                    .pressure_ns
                    .saturating_add(started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            }
        } else if !fits_bytes(state.charged, charge, self.limit) {
            state.collect();
        }
        if !fits_bytes(state.charged, charge, self.limit) {
            return None;
        }
        state.charged += charge;
        Some(Reservation {
            pool: self.clone(),
            charge,
        })
    }

    pub(crate) fn copy(self: &Arc<Self>, bytes: &[u8]) -> Option<SharedPayload> {
        if self.unique {
            return None;
        }
        let hash = self.hash.hash_one(bytes);
        if let Some(owner) = self.state.lock().unwrap().matching(hash, bytes) {
            return Some(owner);
        }
        let reservation = self.reserve(bytes.len())?;
        let mut owned = reservation.allocate()?;
        // Only push into an already checked capacity. No implicit growth
        // or post-copy shrink allocation is required.
        for &byte in bytes {
            owned.push(byte);
        }
        reservation.publish_hashed(owned, hash)
    }
}

pub(crate) struct Reservation {
    pool: Arc<BytePool>,
    charge: usize,
}

/// Mutable, exactly requested input storage. Drop the bytes before the
/// reservation on cancellation, read failure, or any other early return.
pub(crate) struct ReservedBuffer {
    bytes: Vec<u8>,
    reservation: Reservation,
}

impl ReservedBuffer {
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.bytes
    }

    pub(crate) fn publish(self) -> Option<SharedPayload> {
        let Self { bytes, reservation } = self;
        reservation.publish(bytes)
    }
}

impl Reservation {
    // A fallible bounded allocation request, with observed capacity checked
    // before writing data. Allocator overhead and RSS are not modeled.
    fn allocate(&self) -> Option<Vec<u8>> {
        let capacity = self.charge.checked_sub(BODY_OVERHEAD)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(capacity).ok()?;
        (bytes.capacity() == capacity).then_some(bytes)
    }

    #[allow(clippy::same_item_push)] // push within checked capacity
    pub(crate) fn zeroed(self) -> Option<ReservedBuffer> {
        let mut bytes = self.allocate()?;
        for _ in 0..self.charge - BODY_OVERHEAD {
            bytes.push(0);
        }
        Some(ReservedBuffer {
            bytes,
            reservation: self,
        })
    }

    // Value backing is independent of the content-deduplicating body pools.
    // Each allocation is tracked once, even when equal bytes recur.
    pub(crate) fn publish_unique(mut self, bytes: Vec<u8>) -> Option<SharedPayload> {
        if bytes.capacity() > self.charge - BODY_OVERHEAD {
            drop(bytes);
            return None;
        }
        let owner = SharedPayload::from_vec(bytes, self.charge - BODY_OVERHEAD)?;
        let weak = owner.weak();
        let mut state = self.pool.state.lock().unwrap();
        let tracked = Tracked {
            owner: weak,
            charge: self.charge,
        };
        if self.pool.unique {
            state.unique_live.push_back(tracked);
        } else {
            let identity = self.pool.hash.hash_one(tracked.owner.as_ptr());
            state.live.entry(identity).or_default().push(tracked);
        }
        self.charge = 0;
        Some(owner)
    }

    pub(crate) fn publish(self, bytes: Vec<u8>) -> Option<SharedPayload> {
        let hash = self.pool.hash.hash_one(bytes.as_slice());
        self.publish_hashed(bytes, hash)
    }

    fn publish_hashed(mut self, bytes: Vec<u8>, hash: u64) -> Option<SharedPayload> {
        if self.pool.unique || bytes.capacity() > self.charge - BODY_OVERHEAD {
            drop(bytes);
            return None;
        }
        let mut state = self.pool.state.lock().unwrap();
        if let Some(owner) = state.matching(hash, &bytes) {
            // The matching owner is independently pinned. Keep the
            // duplicate's reservation until its allocation is destroyed,
            // without running the allocator under the pool lock.
            drop(state);
            drop(bytes);
            return Some(owner);
        }
        let owner = SharedPayload::from_vec(bytes, self.charge - BODY_OVERHEAD)?;
        state.live.entry(hash).or_default().push(Tracked {
            owner: owner.weak(),
            charge: self.charge,
        });
        self.charge = 0;
        Some(owner)
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.charge != 0 {
            self.pool.state.lock().unwrap().charged -= self.charge;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_input_buffer_cancels_or_transfers_exact_charge() {
        let pool = BytePool::new(BODY_OVERHEAD + 16);
        let mut input = pool.reserve(16).unwrap().zeroed().unwrap();
        assert_eq!(input.as_mut_slice(), &[0; 16]);
        input.as_mut_slice().copy_from_slice(&[9; 16]);
        assert!(pool.reserve(0).is_none());
        drop(input);
        assert_eq!(pool.charged(), 0);

        let mut input = pool.reserve(16).unwrap().zeroed().unwrap();
        input.as_mut_slice().copy_from_slice(&[7; 16]);
        let owner = input.publish().unwrap();
        assert_eq!(owner.capacity(), 16);
        assert_eq!(owner.as_slice(), &[7; 16]);
        assert!(pool.reserve(0).is_none());
        drop(owner);
        assert!(pool.reserve(16).is_some());
    }

    #[test]
    fn unrepresentable_input_allocation_rolls_back_reservation() {
        let pool = BytePool::new(usize::MAX);
        let reservation = pool.reserve(usize::MAX - BODY_OVERHEAD).unwrap();
        assert!(reservation.zeroed().is_none());
        assert_eq!(pool.charged(), 0);
    }

    #[test]
    fn duplicate_publication_preserves_existing_backing_charge() {
        let unit = BODY_OVERHEAD + 8;
        let pool = BytePool::new(2 * unit);
        let original = pool.copy(&[7; 8]).unwrap();
        let mut pending = pool.reserve(8).unwrap().zeroed().unwrap();
        pending.as_mut_slice().copy_from_slice(&[7; 8]);
        assert_eq!(pool.charged(), 2 * unit);
        let duplicate = pending.publish().unwrap();
        assert!(original.weak().ptr_eq(&duplicate.weak()));
        assert_eq!(pool.charged(), unit);
        assert_eq!(duplicate.capacity(), 8);
        drop(original);
        assert_eq!(pool.charged(), unit);
        drop(duplicate);
        assert!(pool.reserve(8).is_some());
    }

    #[test]
    fn snapshot_distinguishes_live_expired_and_reserved_without_collecting() {
        let pool = BytePool::new(4096);
        let live = pool.copy(&[1; 8]).unwrap();
        let expired = pool.copy(&[2; 16]).unwrap();
        let duplicate = live.share();
        drop(expired);
        let reservation = pool.reserve(32).unwrap();
        let charged = 3 * BODY_OVERHEAD + 56;
        assert_eq!(
            pool.snapshot(4096),
            Some((true, 2, BODY_OVERHEAD + 8, BODY_OVERHEAD + 16, charged))
        );
        assert_eq!(pool.snapshot(0), Some((false, 0, 0, 0, charged)));
        assert_eq!(pool.charged(), charged);
        drop((live, duplicate, reservation));
        assert_eq!(
            pool.snapshot(4096),
            Some((true, 2, 0, 2 * BODY_OVERHEAD + 24, 2 * BODY_OVERHEAD + 24))
        );
    }

    #[test]
    fn unique_value_charge_survives_transfer_and_equal_bytes() {
        let pool = BytePool::new_unique(2 * (BODY_OVERHEAD + 8));
        let a = pool.reserve(8).unwrap().publish_unique(vec![1; 8]).unwrap();
        let b = pool.reserve(8).unwrap().publish_unique(vec![1; 8]).unwrap();
        assert_ne!(a.weak().as_ptr(), b.weak().as_ptr());
        let state = a.share();
        let response = a.share();
        drop(a);
        drop(b);
        let c = pool.reserve(8).unwrap().publish_unique(vec![2; 8]).unwrap();
        drop(state);
        assert!(pool.reserve(8).is_none());
        drop(response);
        assert!(pool.reserve(8).is_some());
        drop(c);
    }

    #[test]
    fn unique_pool_rotates_live_owners_and_reclaims_churn_before_pressure() {
        let unit = BODY_OVERHEAD + 8;
        let pool = BytePool::new_unique(128 * unit);
        let live: Vec<_> = (0..64)
            .map(|_| pool.reserve(8).unwrap().publish_unique(vec![1; 8]).unwrap())
            .collect();
        for _ in 0..10000 {
            let transient = pool.reserve(8).unwrap().publish_unique(vec![2; 8]).unwrap();
            drop(transient);
        }
        let state = pool.state.lock().unwrap();
        assert!(state.charged <= 80 * unit);
        assert_eq!(state.pressure_sweeps, 0);
        assert!(state.sweep_visits <= 8 * 10064);
        assert!(state.sweep_released >= 9984 * unit as u64);
        drop(state);
        assert_eq!(live.len(), 64);
        drop(live);
        assert!(pool.reserve(8).is_some());
    }

    #[test]
    fn unique_pool_pressure_fallback_finds_dead_owner_beyond_normal_quantum() {
        let unit = BODY_OVERHEAD + 8;
        let pool = BytePool::new_unique(32 * unit);
        let mut live: Vec<_> = (0..32)
            .map(|_| pool.reserve(8).unwrap().publish_unique(vec![1; 8]).unwrap())
            .collect();
        // Select an actual tail record (normal rotation order varies).
        let tail = pool
            .state
            .lock()
            .unwrap()
            .unique_live
            .back()
            .unwrap()
            .owner
            .clone();
        let index = live.iter().position(|v| v.weak().ptr_eq(&tail)).unwrap();
        drop(tail);
        drop(live.swap_remove(index));
        let reservation = pool.reserve(8).unwrap();
        assert_eq!(pool.state.lock().unwrap().pressure_sweeps, 1);
        assert_eq!(pool.charged(), 32 * unit);
        drop(reservation);
        assert_eq!(pool.charged(), 31 * unit);
    }

    #[test]
    fn reservation_follows_last_body_owner_and_reclaims_canceled_input() {
        let pool = BytePool::new(BODY_OVERHEAD + 32);
        let reservation = pool.reserve(32).unwrap();
        assert!(pool.reserve(0).is_none());
        drop(reservation);
        let body = pool.copy(&[7; 32]).unwrap();
        let retained = body.share();
        drop(body);
        assert!(pool.reserve(1).is_none());
        let retransmitted = pool.copy(&[7; 32]).unwrap();
        assert!(pool.copy(&[8; 32]).is_none());
        drop(retained);
        drop(retransmitted);
        assert!(pool.copy(&[8; 32]).is_some());
    }
}
