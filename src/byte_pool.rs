//! Capacity reservations for immutable binary bodies, including retained history.
use crate::payload::{Payload, SharedPayload, fits_bytes};
use std::{
    collections::{HashMap, hash_map::RandomState},
    hash::BuildHasher,
    sync::{Arc, Mutex, Weak},
};

/// Charge the body capacity plus a fixed allowance for ownership and tracking.
pub(crate) const BODY_OVERHEAD: usize = 192;

pub(crate) struct BytePool {
    limit: usize,
    state: Mutex<State>,
    hash: RandomState,
}

#[derive(Default)]
struct State {
    charged: usize,
    live: HashMap<u64, Vec<Tracked>>,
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
        let mut entries = state.live.values().flatten();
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
    }

    pub(crate) fn reserve(self: &Arc<Self>, capacity: usize) -> Option<Reservation> {
        let charge = capacity.checked_add(BODY_OVERHEAD)?;
        let mut state = self.state.lock().unwrap();
        if !fits_bytes(state.charged, charge, self.limit) {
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
        let hash = self.hash.hash_one(bytes);
        if let Some(owner) = self.state.lock().unwrap().matching(hash, bytes) {
            return Some(owner);
        }
        self.reserve(bytes.len())?
            .publish_hashed(bytes.to_vec().into_boxed_slice().into_vec(), hash)
    }
}

pub(crate) struct Reservation {
    pool: Arc<BytePool>,
    charge: usize,
}

impl Reservation {
    // Value backing is independent of the content-deduplicating body pools.
    // Each allocation is tracked once, even when equal bytes recur.
    pub(crate) fn publish_unique(mut self, bytes: Vec<u8>) -> Option<SharedPayload> {
        if bytes.capacity() > self.charge - BODY_OVERHEAD {
            return None;
        }
        let owner = SharedPayload::from_vec(bytes, self.charge - BODY_OVERHEAD)?;
        let weak = owner.weak();
        let identity = self.pool.hash.hash_one(weak.as_ptr());
        let mut state = self.pool.state.lock().unwrap();
        state.live.entry(identity).or_default().push(Tracked {
            owner: weak,
            charge: self.charge,
        });
        self.charge = 0;
        Some(owner)
    }

    pub(crate) fn publish(self, bytes: Vec<u8>) -> Option<SharedPayload> {
        let hash = self.pool.hash.hash_one(bytes.as_slice());
        self.publish_hashed(bytes, hash)
    }

    fn publish_hashed(mut self, bytes: Vec<u8>, hash: u64) -> Option<SharedPayload> {
        if bytes.capacity() > self.charge - BODY_OVERHEAD {
            return None;
        }
        let mut state = self.pool.state.lock().unwrap();
        if let Some(owner) = state.matching(hash, &bytes) {
            state.charged -= self.charge;
            self.charge = 0;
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
        let pool = BytePool::new(2 * (BODY_OVERHEAD + 8));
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
