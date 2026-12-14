//! Verified sequential KV storage and indexed request deduplication.
//! The request index uses standard vstd BTreeMap specifications.
//! Tombstones preserve key uniqueness; space is O(distinct keys).
use std::collections::BTreeMap;
use vstd::prelude::*;

verus! {

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cell {
    pub key: u32,
    pub value: Option<u64>,
}

pub struct Store {
    cells: Vec<Cell>,
}

pub open spec fn distinct(s:Seq<Cell>) -> bool {
    forall|i:int,j:int|0<=i<s.len() && 0<=j<s.len()
        && (#[trigger] s[i]).key==(#[trigger] s[j]).key ==> i==j
}
pub open spec fn has_key(s:Seq<Cell>,k:u32) -> bool {
    exists|i:int|0<=i<s.len() && (#[trigger] s[i]).key==k
}
pub open spec fn lookup(s:Seq<Cell>,k:u32) -> Option<u64> {
    if has_key(s,k) {
        s[choose|i:int|0<=i<s.len() && (#[trigger] s[i]).key==k].value
    } else {None}
}

proof fn lookup_at(s:Seq<Cell>,i:int)
    requires distinct(s),0<=i<s.len()
    ensures lookup(s,s[i].key)==s[i].value
{
    let k=s[i].key;
    assert(has_key(s,k));
    let j=choose|j:int|0<=j<s.len() && (#[trigger] s[j]).key==k;
    assert(i==j);
}

impl Store {
    pub closed spec fn view(&self)->Seq<Cell> {self.cells@}
    pub open spec fn wf(&self)->bool {distinct(self.view())}
    pub fn new()->(s:Self)
        ensures s.wf(),s.view().len()==0
    {
        Self{cells:Vec::new()}
    }
    fn index(&self,k:u32)->(r:Option<usize>)
        ensures match r {
            Some(i)=>i<self.view().len() && self.view()[i as int].key==k,
            None=>!has_key(self.view(),k),
        }
    {
        let mut i=0usize;
        while i<self.cells.len()
            invariant i<=self.cells.len(),
                forall|j:int|0<=j<i ==> (#[trigger] self.view()[j]).key!=k
            decreases self.cells.len()-i
        {
            if self.cells[i].key==k {return Some(i);}
            i+=1;
        }
        None
    }
    pub fn get(&self,k:u32)->(r:Option<u64>)
        requires self.wf()
        ensures r==lookup(self.view(),k)
    {
        match self.index(k) {
            Some(i)=>{
                proof {lookup_at(self.view(),i as int);}
                self.cells[i].value
            },
            None=>None,
        }
    }
    /// PUT Some(v), DELETE None. Return the previous value.
    pub fn write(&mut self,k:u32,v:Option<u64>)->(r:Option<u64>)
        requires old(self).wf()
        ensures final(self).wf(),
            r==lookup(old(self).view(),k),
            forall|key:u32| #[trigger] lookup(final(self).view(),key)==
                if key==k {v} else {lookup(old(self).view(),key)}
    {
        let ghost before=self.view();
        let idx=self.index(k);
        let result=match idx {
            Some(i)=>{
                let prev=self.cells[i].value;
                proof {lookup_at(before,i as int);}
                self.cells[i]=Cell{key:k,value:v};
                prev
            },
            None=>{
                self.cells.push(Cell{key:k,value:v});
                None
            },
        };
        proof {
            let after=self.view();
            let pos=match idx {Some(i)=>i as int,None=>before.len() as int};
            assert(0<=pos<after.len());
            assert(after[pos]==(Cell{key:k,value:v}));
            assert forall|i:int|0<=i<after.len() && i!=pos
                implies i<before.len() && #[trigger] after[i]==before[i] by {};
            assert forall|i:int|0<=i<before.len() && i!=pos
                implies i<after.len() && #[trigger] before[i]==after[i] by {};
            assert forall|i:int,j:int|0<=i<after.len() && 0<=j<after.len()
                && (#[trigger] after[i]).key==(#[trigger] after[j]).key implies i==j by {
                if i==pos && j!=pos {
                    assert(before[j].key==k);
                    match idx {Some(p)=>{assert(before[p as int].key==k); assert(j==p);},None=>{assert(has_key(before,k));}}
                    assert(false);
                } else if j==pos && i!=pos {
                    assert(before[i].key==k);
                    match idx {Some(p)=>{assert(before[p as int].key==k); assert(i==p);},None=>{assert(has_key(before,k));}}
                    assert(false);
                } else if i!=pos && j!=pos {assert(before[i].key==before[j].key);}
            }
            assert(distinct(after));
            lookup_at(after,pos);
            assert forall|key:u32| #[trigger] lookup(after,key)==
                if key==k {v} else {lookup(before,key)} by {
                if key!=k {
                    if has_key(before,key) {
                        let j=choose|j:int|0<=j<before.len() && (#[trigger] before[j]).key==key;
                        assert(j!=pos);
                        lookup_at(before,j);
                        lookup_at(after,j);
                    } else if has_key(after,key) {
                        let j=choose|j:int|0<=j<after.len() && (#[trigger] after[j]).key==key;
                        assert(j!=pos);
                        assert(before[j].key==key);
                        assert(has_key(before,key));
                        assert(false);
                    }
                }
            }
        }
        result
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct RequestId {
    pub client:u64,
    pub sequence:u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Operation {
    Get{key:u32},
    Put{key:u32,value:u64},
    Delete{key:u32},
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Request {
    pub id:RequestId,
    pub operation:Operation,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Response {
    Value(Option<u64>),
    IdConflict,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Applied {
    pub request:Request,
    pub response:Response,
}
pub open spec fn response_for(s:Seq<Cell>,op:Operation)->Response {
    match op {
        Operation::Get{key}|Operation::Put{key,..}|Operation::Delete{key}=>Response::Value(lookup(s,key)),
    }
}
pub open spec fn next_value(s:Seq<Cell>,op:Operation,key:u32)->Option<u64> {
    match op {
        Operation::Put{key:k,value} if key==k=>Some(value),
        Operation::Delete{key:k} if key==k=>None,
        _=>lookup(s,key),
    }
}
impl Store {
    pub(crate) fn execute_operation(&mut self,op:Operation)->(r:Response)
        requires old(self).wf()
        ensures final(self).wf(),r==response_for(old(self).view(),op),
            forall|k:u32| #[trigger] lookup(final(self).view(),k)==next_value(old(self).view(),op,k)
    {
        Response::Value(match op {
            Operation::Get{key}=>self.get(key),
            Operation::Put{key,value}=>self.write(key,Some(value)),
            Operation::Delete{key}=>self.write(key,None),
        })
    }
}
pub open spec fn same_request_id(a:RequestId,b:RequestId)->bool {a==b}
pub open spec fn packed(id:RequestId)->u128 {
    (id.client as int * 18446744073709551616 + id.sequence as int) as u128
}
pub fn pack_id(id:RequestId)->(r:u128)
    ensures r==packed(id)
{
    proof {
        assert(id.client as int * 18446744073709551616 + id.sequence as int <= u128::MAX) by(nonlinear_arith)
            requires 0<=id.client as int<=u64::MAX,0<=id.sequence as int<=u64::MAX;
    }
    id.client as u128 * 18446744073709551616u128 + id.sequence as u128
}
pub proof fn packed_injective(a:RequestId,b:RequestId)
    requires packed(a)==packed(b)
    ensures a==b
{
    assert(a.client as int * 18446744073709551616 + a.sequence as int <= u128::MAX) by(nonlinear_arith)
        requires 0<=a.client as int<=u64::MAX,0<=a.sequence as int<=u64::MAX;
    assert(b.client as int * 18446744073709551616 + b.sequence as int <= u128::MAX) by(nonlinear_arith)
        requires 0<=b.client as int<=u64::MAX,0<=b.sequence as int<=u64::MAX;
    assert(a.client as int * 18446744073709551616 + a.sequence as int
        == b.client as int * 18446744073709551616 + b.sequence as int);
    assert(a.client==b.client);
    assert(a.sequence==b.sequence);
}
fn op_eq(a:Operation,b:Operation)->(r:bool)
    ensures r==(a==b)
{
    match (a,b) {
        (Operation::Get{key:a},Operation::Get{key:b})=>a==b,
        (Operation::Put{key:a,value:x},Operation::Put{key:b,value:y})=>a==b && x==y,
        (Operation::Delete{key:a},Operation::Delete{key:b})=>a==b,
        _=>false,
    }
}
pub open spec fn unique_ids(s:Seq<Applied>)->bool {
    forall|i:int,j:int|0<=i<s.len() && 0<=j<s.len()
        && (#[trigger] s[i]).request.id==(#[trigger] s[j]).request.id ==> i==j
}
pub open spec fn has_id(s:Seq<Applied>,id:RequestId)->bool {
    exists|i:int|0<=i<s.len() && (#[trigger] s[i]).request.id==id
}
pub open spec fn cached(s:Seq<Applied>,req:Request)->Option<Response> {
    if has_id(s,req.id) {
        let i=choose|i:int|0<=i<s.len() && (#[trigger] s[i]).request.id==req.id;
        Some(if s[i].request.operation==req.operation {s[i].response} else {Response::IdConflict})
    } else {None}
}
proof fn cached_at(s:Seq<Applied>,r:Request,i:int)
    requires unique_ids(s),0<=i<s.len(),s[i].request.id==r.id
    ensures cached(s,r)==Some(if s[i].request.operation==r.operation {s[i].response} else {Response::IdConflict})
{
    assert(has_id(s,r.id));
    let j=choose|j:int|0<=j<s.len() && (#[trigger] s[j]).request.id==r.id;
    assert(i==j);
}

/// Actual sequential application and deduplication kernel. Cache entries
/// persist for the lifetime of this in-memory cluster. No cache GC yet.
pub struct Machine {
    store:Store,
    applied:Vec<Applied>,
    // A node split keeps insertion work local to a tree path. All replicas
    // would otherwise rebuild a growing hash index at the same request count.
    index:BTreeMap<u128,usize>,
}
impl Machine {
    pub closed spec fn state(&self)->Seq<Cell> {self.store.view()}
    pub closed spec fn history(&self)->Seq<Applied> {self.applied@}
    pub closed spec fn index_view(&self)->Map<u128,usize> {self.index@}
    pub open spec fn indexed(h:Seq<Applied>,m:Map<u128,usize>)->bool {
        (forall|i:int|0<=i<h.len() ==> #[trigger] m.contains_key(packed(h[i].request.id))
            && m[packed(h[i].request.id)]==i)
        && (forall|k:u128| #[trigger] m.contains_key(k) ==> m[k]<h.len()
            && packed(h[m[k] as int].request.id)==k)
    }
    pub closed spec fn wf(&self)->bool {
        self.store.wf() && unique_ids(self.history()) && Self::indexed(self.history(),self.index_view())
    }
    pub fn new()->(r:Self)
        ensures r.wf(),r.state().len()==0,r.history().len()==0
    {Self{store:Store::new(),applied:Vec::new(),index:BTreeMap::new()}}
    fn find(&self,id:RequestId)->(r:Option<usize>)
        requires self.wf()
        ensures match r {
            Some(i)=>i<self.history().len() && self.history()[i as int].request.id==id,
            None=>!has_id(self.history(),id),
        }
    {
        let key=pack_id(id);
        match self.index.get(&key) {
            Some(i)=>{
                proof {
                    assert(self.index_view().contains_key(key));
                    assert(self.index_view()[key]==*i);
                    assert(*i<self.history().len());
                    packed_injective(self.history()[*i as int].request.id,id);
                }
                Some(*i)
            },
            None=>{
                proof {
                    assert(!self.index_view().contains_key(key));
                    if has_id(self.history(),id) {
                        let i=choose|i:int|0<=i<self.history().len() && (#[trigger] self.history()[i]).request.id==id;
                        assert(self.index_view().contains_key(packed(self.history()[i].request.id)));
                        assert(false);
                    }
                }
                None
            },
        }
    }
    pub fn completed(&self,req:Request)->(r:Option<Response>)
        requires self.wf()
        ensures r==cached(self.history(),req)
    {
        match self.find(req.id) {
            Some(i)=>{
                proof {cached_at(self.history(),req,i as int);}
                let e=self.applied[i];
                Some(if op_eq(e.request.operation,req.operation) {e.response}else{Response::IdConflict})
            },
            None=>None,
        }
    }
    pub fn completed_count(&self)->(r:usize)
        ensures r==self.history().len()
    {self.applied.len()}
    pub fn has_completed(&self,id:RequestId)->(r:bool)
        requires self.wf()
        ensures r==has_id(self.history(),id)
    {self.find(id).is_some()}
    pub fn get(&self,k:u32)->(r:Option<u64>)
        requires self.wf()
        ensures r==lookup(self.state(),k)
    {self.store.get(k)}

    pub fn execute(&mut self,req:Request)->(r:Response)
        requires old(self).wf()
        ensures final(self).wf(),
            if has_id(old(self).history(),req.id) {
                Some(r)==cached(old(self).history(),req)
                && final(self).state()==old(self).state()
                && final(self).history()==old(self).history()
            } else {
                r==response_for(old(self).state(),req.operation)
                && final(self).history()==old(self).history().push(Applied{request:req,response:r})
                && forall|k:u32| #[trigger] lookup(final(self).state(),k)==next_value(old(self).state(),req.operation,k)
            }
    {
        if let Some(r)=self.completed(req) {return r;}
        let result=self.store.execute_operation(req.operation);
        let ghost old_history=self.history();
        let ghost old_index=self.index_view();
        let key=pack_id(req.id);
        let pos=self.applied.len();
        proof {
            if old_index.contains_key(key) {
                let i=old_index[key];
                assert(i<old_history.len());
                packed_injective(old_history[i as int].request.id,req.id);
                assert(has_id(old_history,req.id));
                assert(false);
            }
        }
        self.applied.push(Applied{request:req,response:result});
        let _previous=self.index.insert(key,pos);
        proof {
            assert(!has_id(old_history,req.id));
            let h=self.history();
            let m=self.index_view();
            assert(m==old_index.insert(key,pos));
            assert forall|i:int|0<=i<h.len() implies #[trigger] m.contains_key(packed(h[i].request.id)) && m[packed(h[i].request.id)]==i by {
                if i==pos {assert(h[i].request.id==req.id);}
                else {
                    assert(h[i]==old_history[i]);
                    assert(old_index.contains_key(packed(h[i].request.id)));
                    assert(packed(h[i].request.id)!=key);
                }
            }
            assert forall|k:u128| #[trigger] m.contains_key(k) implies m[k]<h.len() && packed(h[m[k] as int].request.id)==k by {
                if k==key {assert(m[k]==pos);}
                else {assert(old_index.contains_key(k));assert(m[k]==old_index[k]);assert(h[m[k] as int]==old_history[old_index[k] as int]);}
            }
            assert(Self::indexed(h,m));
            assert forall|i:int,j:int|0<=i<h.len() && 0<=j<h.len()
                && (#[trigger] h[i]).request.id==(#[trigger] h[j]).request.id implies i==j by {
                if i==old_history.len() && j<old_history.len() {
                    assert(old_history[j].request.id==req.id);
                    assert(has_id(old_history,req.id));
                    assert(false);
                } else if j==old_history.len() && i<old_history.len() {
                    assert(old_history[i].request.id==req.id);
                    assert(has_id(old_history,req.id));
                    assert(false);
                } else if i<old_history.len() && j<old_history.len() {
                    assert(old_history[i].request.id==old_history[j].request.id);
                }
            }
        }
        result
    }
}

} // verus!

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for Machine {
    fn default() -> Self {
        Self::new()
    }
}
