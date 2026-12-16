//! Verified routing arithmetic and bounded decision reorder buffer.
//! The buffer accepts already-authentic decisions; it does not establish
//! consensus provenance or the distributed worker/channel refinement.
use crate::rules::{Command, ExactEq, Tail, Value};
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
        r.1 as int==slot as int / lanes as int,
        slot as int==r.1 as int * lanes as int+r.0 as int
{
    let lane=(slot % lanes as u64) as u16;
    let round=slot / lanes as u64;
    proof {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(slot as int,lanes as int);
        assert(lane as int==slot as int % lanes as int);
        assert(round as int==slot as int / lanes as int);
        assert(slot as int==lanes as int * round as int+lane as int);
        assert(lanes as int * round as int==round as int * lanes as int) by(nonlinear_arith);
    }
    (lane,round)
}
pub fn join(lane:u16,round:u64,lanes:u16)->(r:Option<u64>)
    requires lanes>0,lane<lanes
    ensures match r {
        Some(s)=>s as int==round as int * lanes as int+lane as int,
        None=>round as int * lanes as int+lane as int>u64::MAX,
    }
{
    proof {
        assert(round as int * lanes as int+lane as int <= u128::MAX) by(nonlinear_arith)
            requires 0<=round as int<=u64::MAX,0<=lanes as int<=u16::MAX,0<=lane as int<=u16::MAX;
    }
    let wide=round as u128 * lanes as u128+lane as u128;
    if wide>u64::MAX as u128 {None} else {Some(wide as u64)}
}

/// Reserved system command. No real proxy has this ID. It is a proposal,
/// not a unilateral gap skip. The merger translates a decided one to Empty.
pub open spec fn idle_spec(c:Command,lane:u16)->bool {
    c.proxy==u16::MAX && c.proxy_sequence==lane && c.client==0 && c.sequence==0
    && c.operation==0 && c.key==0 && c.value==0
    && c.tail.view().len()==0 && c.tail.binary_view().is_none()
}
pub fn idle_command(lane:u16)->(r:Command)
    ensures idle_spec(r,lane)
{
    Command{client:0,sequence:0,proxy_sequence:lane as u64,proxy:u16::MAX,
        operation:0,key:0,value:0,tail:Tail::empty()}
}

pub fn is_idle(c:&Command,lane:u16)->(r:bool)
    ensures r==idle_spec(*c,lane)
{
    let marker=idle_command(lane);
    proof {
        if idle_spec(*c,lane) {
            assert(c.tail.view() =~= marker.tail.view());
            assert(c.model()==marker.model());
        }
    }
    c.exact_eq(&marker)
}
pub fn normalize(v:Value,lane:u16)->(r:Value)
    ensures r==match v {Value::Command(c) if idle_spec(c,lane)=>Value::Empty,_=>v}
{
    match &v {
        Value::Command(c) if is_idle(c,lane)=>Value::Empty,
        _=>v,
    }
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
    pub open spec fn wf(&self)->bool {
        self.contents().len()>0 &&
        forall|i:int|0<=i<self.contents().len() ==>
            match (#[trigger] self.contents()[i]) {
                Some((s,_))=>self.cursor()<=s && s as int-self.cursor()<self.contents().len()
                    && s as int % (self.contents().len() as int)==i && s<u64::MAX,
                None=>true,
            }
    }
    pub fn new(capacity:usize)->(r:Self)
        requires capacity>0
        ensures r.wf(),r.cursor()==0,r.contents().len()==capacity,
            forall|i:int|0<=i<capacity ==> (#[trigger] r.contents()[i]).is_none()
    {
        let mut cells:Vec<Option<(u64,Value)>>=Vec::with_capacity(capacity);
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
                    && old(self).contents()[slot as int % (old(self).contents().len() as int)].is_none()
                    && final(self).contents()==old(self).contents().update(slot as int % (old(self).contents().len() as int),Some((slot,value))),
                _=>final(self).contents()==old(self).contents(),
            }
    {
        if slot<self.next {return Offer::Old;}
        if slot==u64::MAX || slot-self.next>=self.cells.len() as u64 {return Offer::Outside;}
        let i=(slot%self.cells.len() as u64) as usize;
        if let Some((s,v))=&self.cells[i] {
            if *s==slot && v.exact_eq(&value) {return Offer::Duplicate;}
            return Offer::Conflict;
        }
        let ghost before=self.contents();
        self.cells[i]=Some((slot,value));
        proof {
            assert forall|j:int|0<=j<self.contents().len() implies
                match (#[trigger] self.contents()[j]) {
                    Some((s,_))=>self.cursor()<=s && s as int-self.cursor()<self.contents().len()
                        && s as int % (self.contents().len() as int)==j && s<u64::MAX,
                    None=>true,
                } by {
                if j!=i {assert(self.contents()[j]==before[j]);}
            }
        }
        Offer::Inserted
    }
    /// Remove only the exact next global slot; never skip an absent slot.
    pub fn pop(&mut self)->(r:Option<(u64,Value)>)
        requires old(self).wf()
        ensures final(self).wf(),final(self).contents().len()==old(self).contents().len(),
            match r {
                None=>final(self).cursor()==old(self).cursor() && final(self).contents()==old(self).contents(),
                Some((slot,v))=>slot==old(self).cursor() && final(self).cursor()==old(self).cursor()+1
                    && old(self).contents()[slot as int % (old(self).contents().len() as int)]==Some((slot,v))
                    && final(self).contents()==old(self).contents().update(slot as int % (old(self).contents().len() as int),None),
            }
    {
        if self.next==u64::MAX {return None;}
        let i=(self.next%self.cells.len() as u64) as usize;
        match &self.cells[i] {
            Some((s,v)) if *s==self.next=>{
                let s=*s;
                let v=v.share();
                let ghost before=self.contents();
                let ghost cursor=self.cursor();
                self.cells[i]=None;
                self.next+=1;
                proof {
                    assert forall|j:int|0<=j<self.contents().len() implies
                        match (#[trigger] self.contents()[j]) {
                            Some((t,_))=>self.cursor()<=t && t as int-self.cursor()<self.contents().len()
                                && t as int % (self.contents().len() as int)==j && t<u64::MAX,
                            None=>true,
                        } by {
                        if j!=i {
                            assert(self.contents()[j]==before[j]);
                            if let Some((t,_))=before[j] {
                                assert(t as int % (before.len() as int)==j);
                                assert(t as int!=cursor);
                            }
                        }
                    }
                }
                return Some((s,v));
            },
            _=>{},
        }
        None
    }
}
} // verus!

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn merge_holds_gaps_and_wraps_without_overwriting() {
        let mut w = Window::new(4);
        let a = Value::Command(Command::sample(1));
        let b = Value::Command(Command::sample(2));
        assert_eq!(w.offer(3, a.clone()), Offer::Inserted);
        assert_eq!(w.offer(1, b.clone()), Offer::Inserted);
        assert_eq!(w.pop(), None);
        assert_eq!(w.offer(4, b.clone()), Offer::Outside);
        assert_eq!(w.offer(1, b.clone()), Offer::Duplicate);
        assert_eq!(w.offer(1, a.clone()), Offer::Conflict);
        assert_eq!(w.offer(0, Value::Empty), Offer::Inserted);
        assert_eq!(w.pop(), Some((0, Value::Empty)));
        assert_eq!(w.pop(), Some((1, b.clone())));
        assert_eq!(w.pop(), None);
        assert_eq!(w.offer(4, b.clone()), Offer::Inserted);
        assert_eq!(w.offer(2, a.clone()), Offer::Inserted);
        assert_eq!(w.pop(), Some((2, a.clone())));
        assert_eq!(w.pop(), Some((3, a.clone())));
        assert_eq!(w.pop(), Some((4, b)));
        assert_eq!(w.offer(1, a.clone()), Offer::Old);
    }
    #[test]
    fn routing_round_trips_and_balances_each_proxy() {
        for n in 1..=64u16 {
            for slot in [0, 1, 63, 64, 1000, u64::MAX] {
                let (lane, round) = split(slot, n);
                assert_eq!(join(lane, round, n), Some(slot));
            }
            for proxy in [0, 1, 2, u16::MAX - 1] {
                let mut counts = vec![0usize; n as usize];
                for s in 0..(n as u64 * 3) {
                    counts[partition(s, proxy, n) as usize] += 1;
                }
                assert!(counts.iter().all(|&v| v == 3));
            }
        }
        assert_eq!(join(1, u64::MAX, 2), None);
    }
}
