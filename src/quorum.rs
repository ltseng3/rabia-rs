use crate::{Error, PeerId};

/// One immutable entry per sender. The caller freezes this collector at q.
/// Never trusts the number of network deliveries as a quorum count.
#[derive(Debug)]
pub(crate) struct Collector<T> {
    entries: Vec<Option<T>>,
    count: usize,
    q: usize,
}

impl<T: Copy + Eq> Collector<T> {
    pub(crate) fn new(n: usize, q: usize, own: PeerId, value: T) -> Self {
        let mut entries = vec![None; n];
        entries[usize::from(own.0)] = Some(value);
        Self {
            entries,
            count: 1,
            q,
        }
    }

    pub(crate) fn insert(&mut self, sender: PeerId, value: T) -> Result<bool, Error> {
        let entry = &mut self.entries[usize::from(sender.0)];
        match *entry {
            Some(old) if old == value => Ok(false),
            Some(_) => Err(Error::ConflictingDuplicate { sender }),
            None => {
                debug_assert!(self.count < self.q);
                *entry = Some(value);
                self.count += 1;
                Ok(true)
            }
        }
    }

    pub(crate) fn entries(&self) -> &[Option<T>] {
        &self.entries
    }

    pub(crate) fn ready(&self) -> bool {
        self.count == self.q
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = T> + '_ {
        self.entries.iter().filter_map(|entry| *entry)
    }

    /// For exactly q frozen distinct receipts, majority >= q is unanimity.
    /// No general majority algorithm or hash table is needed.
    pub(crate) fn majority(&self) -> Option<T> {
        debug_assert!(self.ready());
        let first = self.values().next()?;
        self.values().all(|value| value == first).then_some(first)
    }
}
