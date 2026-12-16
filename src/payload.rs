//! V15a: bounded immutable owned bytes, independent of consensus semantics.
//! The transport shares these through Arc; the verified kernel owns the Vec.
use std::sync::Arc;
use vstd::prelude::*;

verus! {

#[derive(Debug)]
pub struct Payload {
    bytes: Vec<u8>,
}

impl Payload {
    pub closed spec fn view(&self) -> Seq<u8> { self.bytes@ }

    /// Move the existing allocation, accepting exactly the specified length range.
    pub fn from_vec(bytes: Vec<u8>, limit: usize) -> (r: Option<Self>)
        ensures
            match r {
                Some(p) => bytes@.len() <= limit && p.view() == bytes@,
                None => bytes@.len() > limit,
            }
    {
        if bytes.len() > limit { return None; }
        Some(Self { bytes })
    }

    pub fn as_slice(&self) -> (r: &[u8])
        ensures r@ == self.view()
    {
        self.bytes.as_slice()
    }

    /// Logical equality does not depend on allocation identity or a digest.
    pub fn exact_eq(&self, other: &Self) -> (r: bool)
        ensures r == (self.view() =~= other.view())
    {
        if self.bytes.len() != other.bytes.len() { return false; }
        let mut i = 0usize;
        while i < self.bytes.len()
            invariant
                i <= self.bytes.len(),
                self.view().len() == other.view().len(),
                forall|j: int| 0 <= j < i ==> self.view()[j] == other.view()[j],
            decreases self.bytes.len() - i
        {
            if self.bytes[i] != other.bytes[i] { return false; }
            i += 1;
        }
        proof { assert(self.view() =~= other.view()); }
        true
    }
}

/// Immutable shared owner. The pinned Verus Arc model preserves its referent
/// across construction and clone; no new trusted specification is needed.
#[derive(Debug)]
pub struct SharedPayload {
    inner: Arc<Payload>,
}

impl SharedPayload {
    pub closed spec fn view(&self) -> Seq<u8> { (*self.inner).view() }

    pub fn from_vec(bytes: Vec<u8>, limit: usize) -> (r: Option<Self>)
        ensures match r {
            Some(p) => bytes@.len() <= limit && p.view() == bytes@,
            None => bytes@.len() > limit,
        }
    {
        if let Some(p) = Payload::from_vec(bytes, limit) {
            return Some(Self { inner: Arc::new(p) });
        }
        None
    }

    pub fn share(&self) -> (r: Self)
        ensures r == *self, r.view() == self.view()
    {
        Self { inner: self.inner.clone() }
    }

    pub fn as_slice(&self) -> (r: &[u8])
        ensures r@ == self.view()
    {
        self.inner.as_slice()
    }

    pub fn exact_eq(&self, other: &Self) -> (r: bool)
        ensures r == (self.view() =~= other.view())
    {
        self.inner.exact_eq(&other.inner)
    }
}

/// Exact additive byte-budget check without integer overflow.
/// This does not reserve memory; the caller owns the accounting policy.
pub fn fits_bytes(used: usize, additional: usize, limit: usize) -> (r: bool)
    ensures r == (used as int + additional as int <= limit as int)
{
    if used > limit { return false; }
    additional <= limit - used
}

/// Preserve the existing nonempty-frame policy independently of prefix width.
pub fn valid_frame_length(length: usize, limit: usize) -> (r: bool)
    ensures r == (0 < length && length <= limit)
{
    length != 0 && length <= limit
}

} // verus!

impl SharedPayload {
    #[allow(dead_code)] // Standalone proof entry points omit the runtime.
    pub(crate) fn upgrade(owner: &std::sync::Weak<Payload>) -> Option<Self> {
        owner.upgrade().map(|inner| Self { inner })
    }

    #[allow(dead_code)] // Standalone proof entry points omit the runtime.
    pub(crate) fn capacity(&self) -> usize {
        self.inner.bytes.capacity()
    }

    #[allow(dead_code)] // Standalone proof entry points omit the runtime.
    pub(crate) fn weak(&self) -> std::sync::Weak<Payload> {
        Arc::downgrade(&self.inner)
    }
}

impl Clone for SharedPayload {
    fn clone(&self) -> Self {
        self.share()
    }
}
impl PartialEq for SharedPayload {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner) || self.exact_eq(other)
    }
}
impl Eq for SharedPayload {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_binary_payloads() {
        for n in [0, 1, 4, 8, 64, 256, 1024, 4096, 65536] {
            let bytes: Vec<u8> = (0..n).map(|i| (i % 256) as u8).collect();
            let a = Payload::from_vec(bytes.clone(), n).unwrap();
            let b = Payload::from_vec(bytes.clone(), n).unwrap();
            assert_eq!(a.as_slice(), bytes.as_slice());
            assert!(a.exact_eq(&b));
            if n > 0 {
                assert!(Payload::from_vec(bytes.clone(), n - 1).is_none());
                let mut changed = bytes.clone();
                changed[n - 1] ^= 1;
                let c = Payload::from_vec(changed, n).unwrap();
                assert!(!a.exact_eq(&c));
                let d = Payload::from_vec(bytes[..n - 1].to_vec(), n).unwrap();
                assert!(!a.exact_eq(&d));
            }
        }
    }

    #[test]
    fn byte_budget_and_frame_boundaries() {
        for limit in 0..=16 {
            for used in 0..=20 {
                for additional in 0..=20 {
                    assert_eq!(
                        fits_bytes(used, additional, limit),
                        used + additional <= limit
                    );
                }
                assert_eq!(valid_frame_length(used, limit), used > 0 && used <= limit);
            }
        }
        assert!(fits_bytes(usize::MAX, 0, usize::MAX));
        assert!(!fits_bytes(usize::MAX, 1, usize::MAX));
        assert!(!fits_bytes(1, usize::MAX, usize::MAX));
        assert!(!fits_bytes(1, 0, 0));
    }

    #[test]
    fn shared_payload_survives_original_owner() {
        let bytes = vec![0, 255, 128, 0];
        let owner = SharedPayload::from_vec(bytes.clone(), 4).unwrap();
        let shared = owner.share();
        drop(owner);
        assert_eq!(shared.as_slice(), bytes.as_slice());
        let other = SharedPayload::from_vec(bytes, 4).unwrap();
        assert!(shared.exact_eq(&other));
        let different = SharedPayload::from_vec(vec![0, 255, 128, 1], 4).unwrap();
        assert!(!shared.exact_eq(&different));
    }
}
