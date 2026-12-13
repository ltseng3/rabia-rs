use crate::sender_row::{Record, SenderRow};
use crate::{Error, PeerId};

/// One immutable entry per sender. The verified row enforces the exact
/// threshold even if a caller accidentally tries to overfill it.
#[derive(Debug)]
pub(crate) struct Collector<T> {
    row: SenderRow<T>,
}

impl<T: Copy + Eq> Collector<T> {
    pub(crate) fn new(n: usize, q: usize, own: PeerId, value: T) -> Result<Self, Error> {
        let row = SenderRow::new(n, q, usize::from(own.0), value).ok_or(Error::InvalidQuorum)?;
        Ok(Self { row })
    }

    pub(crate) fn insert(&mut self, sender: PeerId, value: T) -> Result<bool, Error> {
        match self.row.record(usize::from(sender.0), value) {
            Record::Inserted => Ok(true),
            Record::Existing(old) if old == value => Ok(false),
            Record::Existing(_) => Err(Error::ConflictingDuplicate { sender }),
            Record::Full | Record::OutOfBounds => Err(Error::InvalidQuorum),
        }
    }

    pub(crate) fn entries(&self) -> &[Option<T>] {
        self.row.entries()
    }

    pub(crate) fn ready(&self) -> bool {
        self.row.ready()
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = T> + '_ {
        self.entries().iter().filter_map(|entry| *entry)
    }

    /// For exactly q frozen distinct receipts, majority >= q is unanimity.
    pub(crate) fn majority(&self) -> Option<T> {
        debug_assert!(self.ready());
        let first = self.values().next()?;
        self.values().all(|value| value == first).then_some(first)
    }
}
