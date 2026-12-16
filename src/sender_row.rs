//! Executable sender-indexed receipt storage. The Verus proof and Cargo
//! implementation share this source. No sender can be counted twice.
use vstd::prelude::*;

verus! {

pub enum Record<T> {
    Inserted,
    Occupied(T),
    Full,
    OutOfBounds,
}

#[derive(Debug)]
pub struct SenderRow<T> {
    entries: Vec<Option<T>>,
    filled: usize,
    q: usize,
}

pub open spec fn occupied<T>(r:Seq<Option<T>>) -> nat
    decreases r.len()
{
    if r.len()==0 {0} else {
        occupied(r.drop_last()) + if r.last().is_some() {1nat} else {0nat}
    }
}

proof fn fill_empty<T>(r:Seq<Option<T>>,i:int,v:T)
    requires 0<=i<r.len(),r[i].is_none()
    ensures occupied(r.update(i,Some(v)))==occupied(r)+1
    decreases r.len()
{
    let s=r.update(i,Some(v));
    if i==r.len()-1 {
        assert(s.drop_last() =~= r.drop_last());
        assert(r.last()==None::<T>);
        assert(s.last()==Some(v));
    } else {
        assert(r.drop_last()[i]==r[i]);
        fill_empty(r.drop_last(),i,v);
        assert(s.drop_last() =~= r.drop_last().update(i,Some(v)));
        assert(s.last()==r.last());
    }
    reveal_with_fuel(occupied,2);
}

impl<T> SenderRow<T> {
    pub closed spec fn row(&self) -> Seq<Option<T>> { self.entries@ }
    pub closed spec fn threshold(&self) -> nat { self.q as nat }
    pub closed spec fn count(&self) -> nat { self.filled as nat }
    pub closed spec fn well_formed(&self) -> bool {
        0<self.q<=self.entries@.len()
        && self.filled<=self.q
        && occupied(self.entries@)==self.filled
    }

    /// A valid row starts with exactly the local sender already counted.
    /// Invalid membership/quorum inputs return None, not a panic.
    pub fn new(n:usize,q:usize,own:usize,value:T) -> (r:Option<Self>)
        ensures match r {
            Some(row) => 0<q<=n && own<n && row.well_formed()
                && row.row().len()==n && row.threshold()==q && row.count()==1
                && (forall|j:int|0<=j<n ==> #[trigger] row.row()[j]
                    == if j==own {Some(value)} else {None}),
            None => q==0 || q>n || own>=n,
        }
    {
        if q==0 || q>n || own>=n {
            return None;
        }
        let mut entries:Vec<Option<T>>=Vec::with_capacity(n);
        let mut i=0usize;
        proof { reveal(occupied); }
        while i<n
            invariant
                i<=n,own<n,0<q<=n,entries@.len()==i,
                occupied(entries@)==0,
                forall|j:int|0<=j<i ==> (#[trigger] entries@[j]).is_none(),
            decreases n-i
        {
            let ghost before=entries@;
            entries.push(None);
            proof {
                assert(entries@.drop_last() =~= before);
                assert(entries@.last()==None::<T>);
                reveal_with_fuel(occupied,2);
                assert forall|j:int|0<=j<i+1 implies (#[trigger] entries@[j]).is_none() by {
                    if j<i { assert(entries@[j]==before[j]); }
                }
            }
            i+=1;
        }
        let ghost before=entries@;
        proof { fill_empty(before,own as int,value); }
        entries[own]=Some(value);
        proof {
            assert(entries@ =~= before.update(own as int,Some(value)));
            assert forall|j:int|0<=j<n implies #[trigger] entries@[j]
                == if j==own {Some(value)} else {None} by {
                if j!=own { assert(entries@[j]==before[j]); }
            }
        }
        Some(Self{entries,filled:1,q})
    }

    /// Record an immutable first message. Occupied returns the incoming
    /// value (not a clone of the existing entry); the caller borrows the
    /// existing entry to classify equality. No change on rejected insertions.
    pub fn record(&mut self,sender:usize,value:T) -> (r:Record<T>)
        requires old(self).well_formed()
        ensures
            final(self).well_formed(),
            final(self).threshold()==old(self).threshold(),
            final(self).row().len()==old(self).row().len(),
            match r {
                Record::Inserted => sender<old(self).row().len()
                    && old(self).row()[sender as int].is_none()
                    && old(self).count()<old(self).threshold()
                    && final(self).row()==old(self).row().update(sender as int,Some(value))
                    && final(self).count()==old(self).count()+1,
                Record::Occupied(incoming) => sender<old(self).row().len()
                    && old(self).row()[sender as int].is_some()
                    && incoming==value
                    && final(self).row()==old(self).row() && final(self).count()==old(self).count(),
                Record::Full => sender<old(self).row().len()
                    && old(self).row()[sender as int].is_none()
                    && old(self).count()==old(self).threshold()
                    && final(self).row()==old(self).row() && final(self).count()==old(self).count(),
                Record::OutOfBounds => sender>=old(self).row().len()
                    && final(self).row()==old(self).row() && final(self).count()==old(self).count(),
            }
    {
        if sender>=self.entries.len() {
            return Record::OutOfBounds;
        }
        if self.entries[sender].is_some() {
            return Record::Occupied(value);
        }
        if self.filled==self.q {
            return Record::Full;
        }
        let ghost before=self.entries@;
        proof { fill_empty(before,sender as int,value); }
        self.entries[sender]=Some(value);
        self.filled+=1;
        proof { assert(self.entries@ =~= before.update(sender as int,Some(value))); }
        Record::Inserted
    }

    pub fn entries(&self) -> (r:&[Option<T>])
        ensures r@==self.row()
    {
        self.entries.as_slice()
    }

    pub fn ready(&self) -> (r:bool)
        requires self.well_formed()
        ensures r==(occupied(self.row())==self.threshold())
    {
        self.filled==self.q
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noncopy_binary_entries_keep_first_receipt() {
        use crate::payload::SharedPayload;

        let make = |bytes| SharedPayload::from_vec(bytes, 4096).unwrap();
        let original = make(vec![0, 255, 1, 0]);
        let mut row = SenderRow::new(3, 2, 0, original.share()).unwrap();
        let different = make(vec![0, 255, 1, 1]);
        match row.record(0, different.share()) {
            Record::Occupied(incoming) => {
                assert!(incoming.exact_eq(&different));
                assert!(!incoming.exact_eq(row.entries()[0].as_ref().unwrap()));
            }
            _ => panic!("first receipt overwritten"),
        }
        assert!(row.entries()[0].as_ref().unwrap().exact_eq(&original));
        assert!(matches!(
            row.record(1, make(vec![128; 4096])),
            Record::Inserted
        ));
        assert!(row.ready());
        assert!(matches!(row.record(2, make(vec![])), Record::Full));
        assert!(row.entries()[2].is_none());
    }

    #[test]
    fn first_receipt_is_immutable_and_quorum_is_frozen() {
        for n in 1..=5 {
            for q in 1..=n {
                for own in 0..n {
                    let mut row = SenderRow::new(n, q, own, 42u64).unwrap();
                    let mut expected = vec![None; n];
                    expected[own] = Some(42);
                    for sender in 0..n {
                        let before = expected[sender];
                        let ready = expected.iter().flatten().count() == q;
                        match row.record(sender, sender as u64) {
                            Record::Occupied(v) => {
                                assert!(before.is_some());
                                assert_eq!(v, sender as u64);
                            }
                            Record::Full => assert!(ready && before.is_none()),
                            Record::Inserted => {
                                assert!(!ready && before.is_none());
                                expected[sender] = Some(sender as u64);
                            }
                            Record::OutOfBounds => panic!("valid sender rejected"),
                        }
                        assert_eq!(row.entries(), expected);
                        assert_eq!(row.ready(), expected.iter().flatten().count() == q);
                    }
                    assert!(matches!(row.record(n, 0), Record::OutOfBounds));
                    assert_eq!(row.entries(), expected);
                }
            }
        }
        assert!(SenderRow::new(0, 0, 0, 0u64).is_none());
        assert!(SenderRow::new(3, 4, 0, 0u64).is_none());
        assert!(SenderRow::new(3, 2, 3, 0u64).is_none());
    }
}
