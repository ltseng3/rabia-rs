//! Verified ordered execution of request sequences; snapshots are ghost-only.
use crate::kv::{Applied, Cell, Machine, Request, RequestId, Response};
use vstd::prelude::*;
verus! {
#[allow(dead_code)] // Constructed only in erased specifications.
pub struct Snap {
    pub cells:Seq<Cell>,
    pub applied:Seq<Applied>,
}
pub open spec fn snapshot(m:&Machine)->Snap {
    Snap{cells:m.state(),applied:m.history()}
}
pub open spec fn step_ok(a:Snap,b:Snap,r:Request,result:Response)->bool {
    if crate::kv::has_id(a.applied,r.id) {
        Some(result)==crate::kv::cached(a.applied,r) && a==b
    } else {
        result==crate::kv::response_for(a.cells,r.operation)
        && b.applied==a.applied.push(Applied{request:r,response:result})
        && forall|k:u32| #[trigger] crate::kv::lookup(b.cells,k)==crate::kv::next_value(a.cells,r.operation,k)
    }
}
pub open spec fn sequence_ok(reqs:Seq<Request>,out:Seq<(RequestId,Response)>,trace:Seq<Snap>)->bool {
    out.len()==reqs.len() && trace.len()==reqs.len()+1
    && forall|i:int|0<=i<reqs.len() ==> #[trigger] step_ok(trace[i],trace[i+1],reqs[i],out[i].1)
        && out[i].0==reqs[i].id
}
pub fn execute_requests(machine:&mut Machine,requests:&[Request])->(out:Vec<(RequestId,Response)>)
    requires old(machine).wf()
    ensures final(machine).wf(),
        out@.len()==requests@.len(),
        exists|t:Seq<Snap>| #[trigger] sequence_ok(requests@,out@,t)
            && t[0]==snapshot(old(machine)) && t.last()==snapshot(final(machine))
{
    let mut out=Vec::with_capacity(requests.len());
    let mut i=0usize;
    let ghost start=snapshot(machine);
    let ghost mut trace=seq![start];
    while i<requests.len()
        invariant i<=requests.len(),machine.wf(),
            trace[0]==start,trace.last()==snapshot(machine),
            sequence_ok(requests@.take(i as int),out@,trace),
        decreases requests.len()-i
    {
        let ghost before=snapshot(machine);
        let ghost t=trace;
        let ghost replies=out@;
        let request=requests[i];
        let response=machine.execute(request);
        out.push((request.id,response));
        proof {
            let after=snapshot(machine);
            assert(step_ok(before,after,request,response));
            trace=t.push(after);
            let prefix=requests@.take(i as int);
            let next=requests@.take(i as int+1);
            assert forall|j:int|0<=j<next.len() implies
                #[trigger] step_ok(trace[j],trace[j+1],next[j],out@[j].1)
                && out@[j].0==next[j].id by {
                if j<i {
                    assert(trace[j]==t[j] && trace[j+1]==t[j+1]);
                    assert(next[j]==prefix[j] && out@[j]==replies[j]);
                } else {
                    assert(j==i);
                    assert(trace[j]==before && trace[j+1]==after);
                    assert(next[j]==request && out@[j]==(request.id,response));
                }
            }
            assert(sequence_ok(next,out@,trace));
        }
        i+=1;
    }
    proof {
        assert(requests@.take(i as int) =~= requests@);
        assert(sequence_ok(requests@,out@,trace));
        assert(exists|t:Seq<Snap>| #[trigger] sequence_ok(requests@,out@,t)
            && t[0]==start && t.last()==snapshot(machine));
    }
    out
}

pub struct OrderedMachine {
    machine:Machine,
    next:u64,
}
impl OrderedMachine {
    pub closed spec fn wf(&self)->bool {self.machine.wf()}
    pub closed spec fn index(&self)->int {self.next as int}
    pub closed spec fn snap(&self)->Snap {snapshot(&self.machine)}
    pub fn new()->(r:Self)
        ensures r.wf(),r.index()==0,r.snap().cells.len()==0,r.snap().applied.len()==0
    {Self{machine:Machine::new(),next:0}}
    pub fn next(&self)->(r:u64)
        ensures r==self.index()
    {self.next}
    pub fn completed_count(&self)->(r:usize)
        ensures r==self.snap().applied.len()
    {self.machine.completed_count()}
    pub fn completed(&self,request:Request)->(r:Option<Response>)
        requires self.wf()
        ensures r==crate::kv::cached(self.snap().applied,request)
    {self.machine.completed(request)}
    pub(crate) fn get(&self,key:u32)->(r:Option<u64>)
        requires self.wf()
        ensures r==crate::kv::lookup(self.snap().cells,key)
    {self.machine.get(key)}
    pub(crate) fn has_completed(&self,id:RequestId)->(r:bool)
        requires self.wf()
        ensures r==crate::kv::has_id(self.snap().applied,id)
    {self.machine.has_completed(id)}
    /// The actual application owner's only mutation entry point.
    /// Empty request sequence represents an empty decided slot.
    pub fn apply(&mut self,slot:u64,requests:&[Request])->(r:Option<Vec<(RequestId,Response)>>)
        requires old(self).wf()
        ensures final(self).wf(),
            match r {
                None=> (slot!=old(self).index() || slot==u64::MAX)
                    && final(self).index()==old(self).index()
                    && final(self).snap()==old(self).snap(),
                Some(out)=>slot==old(self).index() && slot<u64::MAX
                    && final(self).index()==old(self).index()+1
                    && out@.len()==requests@.len()
                    && exists|t:Seq<Snap>| #[trigger] sequence_ok(requests@,out@,t)
                        && t[0]==old(self).snap() && t.last()==final(self).snap(),
            }
    {
        if slot!=self.next || slot==u64::MAX {return None;}
        let out=execute_requests(&mut self.machine,requests);
        self.next+=1;
        Some(out)
    }
}

} // verus!

impl Default for OrderedMachine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::Operation;
    #[test]
    fn ordered_machine_rejects_gaps_and_duplicate_slots() {
        let mut app = OrderedMachine::new();
        let r = Request {
            id: RequestId {
                client: 1,
                sequence: 1,
            },
            operation: Operation::Put { key: 0, value: 7 },
        };
        assert!(app.apply(1, &[r]).is_none());
        assert_eq!(app.next(), 0);
        assert!(app.completed(r).is_none());
        assert_eq!(
            app.apply(0, &[r, r]),
            Some(vec![(r.id, Response::Value(None)); 2])
        );
        assert_eq!(app.completed_count(), 1);
        assert!(app.apply(0, &[r]).is_none());
        assert_eq!(app.apply(1, &[]), Some(vec![]));
        assert_eq!(app.next(), 2);
        assert_eq!(app.completed(r), Some(Response::Value(None)));
    }
}
