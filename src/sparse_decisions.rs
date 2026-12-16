//! Sparse storage of authentic learned decisions across the full log capacity.
//! No execution-window restriction. The ordering owner supplies provenance.
use crate::rules::{ExactEq, Value};
use std::collections::HashMap;
use vstd::prelude::*;

verus! {
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum Learn {Inserted,Duplicate,Conflict,Outside}

pub struct SparseDecisions {
    capacity:u64,
    entries:HashMap<u64,Value>,
}
impl SparseDecisions {
    pub closed spec fn limit(&self)->int {self.capacity as int}
    pub closed spec fn contents(&self)->Map<u64,Value> {self.entries@}
    pub open spec fn wf(&self)->bool {
        forall|s:u64| #[trigger] self.contents().contains_key(s) ==> s<self.limit()
    }
    pub fn new(capacity:u64)->(r:Self)
        ensures r.limit()==capacity,r.contents()==Map::<u64,Value>::empty(),r.wf()
    {Self{capacity,entries:HashMap::new()}}
    pub fn len(&self)->usize {self.entries.len()}
    /// Exact acceptance and non-overwrite, not merely one-way insertion safety.
    pub fn offer(&mut self,slot:u64,value:Value)->(r:Learn)
        requires old(self).wf()
        ensures final(self).wf(),final(self).limit()==old(self).limit(),
            r==if slot>=old(self).limit() {Learn::Outside}
                else if old(self).contents().contains_key(slot) {
                    if old(self).contents()[slot].model()==value.model() {Learn::Duplicate} else {Learn::Conflict}
                } else {Learn::Inserted},
            final(self).contents()==if r==Learn::Inserted {
                old(self).contents().insert(slot,value)
            } else {old(self).contents()}
    {
        if slot>=self.capacity {return Learn::Outside;}
        if let Some(v)=self.entries.get(&slot) {
            if v.exact_eq(&value) {return Learn::Duplicate;}
            return Learn::Conflict;
        }
        let ghost before=self.contents();
        let _previous=self.entries.insert(slot,value);
        proof {
            assert(self.contents()==before.insert(slot,value));
            assert forall|s:u64| #[trigger] self.contents().contains_key(s) implies s<self.limit() by {
                if s!=slot {assert(before.contains_key(s));}
            }
        }
        Learn::Inserted
    }
    /// Remove only the caller's exact next slot; no search or gap skip.
    pub fn take(&mut self,slot:u64)->(r:Option<Value>)
        requires old(self).wf()
        ensures final(self).wf(),final(self).limit()==old(self).limit(),
            r==if old(self).contents().contains_key(slot) {Some(old(self).contents()[slot])} else {None},
            final(self).contents()==old(self).contents().remove(slot)
    {
        let ghost before=self.contents();
        let r=self.entries.remove(&slot);
        proof {
            assert(self.contents()==before.remove(slot));
            assert forall|s:u64| #[trigger] self.contents().contains_key(s) implies s<self.limit() by {
                assert(before.contains_key(s));
            }
        }
        r
    }
}
} // verus!

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sparse_far_future_and_conflict() {
        let mut s = SparseDecisions::new(1_000_000);
        let a = Value::Command(crate::Command::sample(1));
        assert_eq!(s.offer(999_999, a.clone()), Learn::Inserted);
        assert_eq!(s.offer(999_999, a.clone()), Learn::Duplicate);
        assert_eq!(s.offer(999_999, Value::Empty), Learn::Conflict);
        assert_eq!(s.offer(1_000_000, a.clone()), Learn::Outside);
        assert_eq!(s.take(0), None);
        assert_eq!(s.len(), 1);
        assert_eq!(s.take(999_999), Some(a));
        assert_eq!(s.take(999_999), None);
    }
}
