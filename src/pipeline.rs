//! Verified routing arithmetic and bounded decision reorder buffer.
//! The buffer accepts already-authentic decisions; it does not establish
//! consensus provenance or the distributed worker/channel refinement.
use crate::rules::{Command, ExactEq, Value};
use vstd::prelude::*;

verus! {
/// Partition without overflowing the proxy sequence counter.
pub fn partition(sequence:u64,proxy:u16,lanes:u16)->(r:u16)
    requires lanes>0
    ensures r<lanes, r as int==((sequence as int % lanes as int)+(proxy as int % lanes as int))%lanes as int
{
    ((sequence % lanes as u64 + proxy as u64 % lanes as u64) % lanes as u64) as u16
}
pub fn split(slot:u64,lanes:u16)->(r:(u16,u64))
    requires lanes>0
    ensures r.0<lanes, r.0 as int==slot as int % lanes as int,
        r.1 as int==slot as int / lanes as int
{
    ((slot % lanes as u64) as u16,slot / lanes as u64)
}
pub fn join(lane:u16,round:u64,lanes:u16)->(r:Option<u64>)
    requires lanes>0,lane<lanes
    ensures match r {
        Some(s)=>s as int==round as int * lanes as int+lane as int,
        None=>round as int * lanes as int+lane as int>u64::MAX,
    }
{
    let n=lanes as u64;
    if round>(u64::MAX-lane as u64)/n {
        proof {assert(round as int*n as int+lane as int>u64::MAX) by(nonlinear_arith);}
        return None;
    }
    proof {assert(round as int*n as int+lane as int<=u64::MAX) by(nonlinear_arith);}
    Some(round*n+lane as u64)
}

/// Reserved system command. No real proxy has this ID. It is a proposal,
/// not a unilateral gap skip. The merger translates a decided one to Empty.
pub fn idle_command(lane:u16)->(r:Command)
    ensures r.proxy==u16::MAX,r.proxy_sequence==lane
{
    Command{client:0,sequence:0,proxy_sequence:lane as u64,proxy:u16::MAX,
        operation:0,key:0,value:0,tail:[None;31]}
}

#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum Offer {Inserted,Duplicate,Conflict,Old,Outside}
pub struct Window {
    next:u64,
    cells:Vec<Option<(u64,Value)>>,
}
impl Window {
    pub closed spec fn cursor(&self)->int {self.next as int}
    pub closed spec fn contents(&self)->Seq<Option<(u64,Value)>> {self.cells@}
    pub open spec fn wf(&self)->bool {self.contents().len()>0}
    pub fn new(capacity:usize)->(r:Self)
        requires capacity>0
        ensures r.wf(),r.cursor()==0,r.contents().len()==capacity,
            forall|i:int|0<=i<capacity ==> (#[trigger] r.contents()[i]).is_none()
    {
        let mut cells=Vec::with_capacity(capacity);
        let mut i=0usize;
        while i<capacity
            invariant i<=capacity,cells@.len()==i,
                forall|j:int|0<=j<i ==> (#[trigger] cells@[j]).is_none()
            decreases capacity-i
        {cells.push(None);i+=1;}
        Self{next:0,cells}
    }
    pub fn next(&self)->(r:u64) ensures r==self.cursor() {self.next}
    /// Every insertion retains the original absolute slot and value. No
    /// replacement, even if the modulo cell is unexpectedly occupied.
    pub fn offer(&mut self,slot:u64,value:Value)->(r:Offer)
        requires old(self).wf()
        ensures final(self).wf(),final(self).cursor()==old(self).cursor(),
            final(self).contents().len()==old(self).contents().len(),
            match r {
                Offer::Inserted=>slot>=old(self).cursor()
                    && slot as int-old(self).cursor()<old(self).contents().len()
                    && slot<u64::MAX
                    && old(self).contents()[slot as int%old(self).contents().len()].is_none()
                    && final(self).contents()==old(self).contents().update(slot as int%old(self).contents().len(),Some((slot,value))),
                _=>final(self).contents()==old(self).contents(),
            }
    {
        if slot<self.next {return Offer::Old;}
        if slot==u64::MAX || slot-self.next>=self.cells.len() as u64 {return Offer::Outside;}
        let i=(slot%self.cells.len() as u64) as usize;
        if let Some((s,v))=self.cells[i] {
            if s==slot && v.exact_eq(value) {return Offer::Duplicate;}
            return Offer::Conflict;
        }
        self.cells[i]=Some((slot,value));
        Offer::Inserted
    }
    /// Remove only the exact next global slot; never skip an absent slot.
    pub fn pop(&mut self)->(r:Option<(u64,Value)>)
        requires old(self).wf()
        ensures final(self).wf(),final(self).contents().len()==old(self).contents().len(),
            match r {
                None=>final(self).cursor()==old(self).cursor() && final(self).contents()==old(self).contents(),
                Some((slot,v))=>slot==old(self).cursor() && final(self).cursor()==old(self).cursor()+1
                    && old(self).contents()[slot as int%old(self).contents().len()]==Some((slot,v))
                    && final(self).contents()==old(self).contents().update(slot as int%old(self).contents().len(),None),
            }
    {
        if self.next==u64::MAX {return None;}
        let i=(self.next%self.cells.len() as u64) as usize;
        if let Some((s,v))=self.cells[i] {
            if s==self.next {
                self.cells[i]=None;
                self.next+=1;
                return Some((s,v));
            }
        }
        None
    }
}
} // verus!
