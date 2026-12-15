//! Verified ordered log application. Historical snapshots are ghost-only.
//! Decision authenticity is an obligation of the surrounding SMR engine.
use crate::kv::{Applied, Cell, Machine, Operation, Request, RequestId, Response};
use crate::rules::{BatchItem, Command, MAX_BATCH_TAIL, Value};
use vstd::prelude::*;

verus! {


/// Scalar projection shared by the inline head and each present tail item.
pub open spec fn request_fields_spec(client:u64,sequence:u64,operation:u8,key:u32,value:u64)->Option<Request> {
    let op=match operation {
        0 if value==0=>Some(Operation::Get{key}),
        1=>Some(Operation::Put{key,value}),
        2 if value==0=>Some(Operation::Delete{key}),
        _=>None,
    };
    match op {
        Some(operation)=>Some(Request{id:RequestId{client,sequence},operation}),
        None=>None,
    }
}
pub fn request_from_fields(client:u64,sequence:u64,operation:u8,key:u32,value:u64)->(r:Option<Request>)
    ensures r==request_fields_spec(client,sequence,operation,key,value)
{
    let op=match operation {
        0 if value==0=>Operation::Get{key},
        1=>Operation::Put{key,value},
        2 if value==0=>Operation::Delete{key},
        _=>return None,
    };
    Some(Request{id:RequestId{client,sequence},operation:op})
}
pub open spec fn first_request_spec(c:Command)->Option<Request> {
    request_fields_spec(c.client,c.sequence,c.operation,c.key,c.value)
}
pub fn first_request_of(c:Command)->(r:Option<Request>)
    ensures r==first_request_spec(c)
{
    request_from_fields(c.client,c.sequence,c.operation,c.key,c.value)
}
pub open spec fn singleton(c:Command)->bool {
    forall|i:int|0<=i<MAX_BATCH_TAIL as int ==> (#[trigger] c.tail@[i]).is_none()
}
pub open spec fn request_spec(c:Command)->Option<Request> {
    if singleton(c) {first_request_spec(c)} else {None}
}
/// The single-request ledger must not silently discard batch tails.
pub fn request_of(c:Command)->(r:Option<Request>)
    ensures r==request_spec(c)
{
    let mut i=0usize;
    while i<MAX_BATCH_TAIL
        invariant i<=MAX_BATCH_TAIL,forall|j:int|0<=j<i ==> (#[trigger] c.tail@[j]).is_none()
        decreases MAX_BATCH_TAIL-i
    {
        if c.tail[i].is_some() {return None;}
        i+=1;
    }
    first_request_of(c)
}
/// Encode one request without constructing or initializing a full Command.
pub fn batch_item_from(r:Request)->(item:BatchItem)
    ensures request_fields_spec(item.client,item.sequence,item.operation,item.key,item.value)==Some(r)
{
    let (operation,key,value)=match r.operation {
        Operation::Get{key}=>(0u8,key,0u64),
        Operation::Put{key,value}=>(1u8,key,value),
        Operation::Delete{key}=>(2u8,key,0u64),
    };
    BatchItem{client:r.id.client,sequence:r.id.sequence,operation,key,value}
}
pub fn command_from(r:Request,proxy:u16,proxy_sequence:u64)->(c:Command)
    ensures request_spec(c)==Some(r),c.proxy==proxy,c.proxy_sequence==proxy_sequence
{
    let item=batch_item_from(r);
    Command{client:item.client,sequence:item.sequence,proxy_sequence,proxy,operation:item.operation,key:item.key,value:item.value,tail:[None;MAX_BATCH_TAIL]}
}

pub struct Snapshot {
    pub state:Seq<Cell>,
    pub applied:Seq<Applied>,
}
pub open spec fn apply_ok(a:Snapshot,b:Snapshot,v:Value)->bool {
    match v {
        Value::Empty=>a==b,
        Value::Command(c)=>match request_spec(c) {
            None=>false,
            Some(req)=>if crate::kv::has_id(a.applied,req.id) {
                a==b
            } else {
                b.applied==a.applied.push(Applied{request:req,response:crate::kv::response_for(a.state,req.operation)})
                && forall|k:u32| #[trigger] crate::kv::lookup(b.state,k)==crate::kv::next_value(a.state,req.operation,k)
            },
        },
    }
}
pub open spec fn timeline_ok(log:Seq<Value>,t:Seq<Snapshot>)->bool {
    t.len()==log.len()+1
    && t[0].state.len()==0 && t[0].applied.len()==0
    && forall|i:int|0<=i<log.len() ==> #[trigger] apply_ok(t[i],t[i+1],log[i])
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum Commit {
    Applied(Option<(RequestId,Response)>),
    WrongSlot,
    InvalidCommand,
}
pub struct Ledger {
    log:Vec<Value>,
    machine:Machine,
    timeline:Ghost<Seq<Snapshot>>,
}
impl Ledger {
    pub closed spec fn history(&self)->Seq<Value>{self.log@}
    pub closed spec fn snapshot(&self)->Snapshot {
        Snapshot{state:self.machine.state(),applied:self.machine.history()}
    }
    pub closed spec fn trace(&self)->Seq<Snapshot>{self.timeline@}
    pub closed spec fn wf(&self)->bool {
        self.machine.wf() && timeline_ok(self.history(),self.trace())
        && self.trace().last()==self.snapshot()
    }
    pub fn new()->(r:Self)
        ensures r.wf(),r.history().len()==0
    {
        let machine=Machine::new();
        let ghost snap=Snapshot{state:machine.state(),applied:machine.history()};
        let ghost timeline=seq![snap];
        Self{log:Vec::new(),machine,timeline:Ghost(timeline)}
    }
    pub fn entries(&self)->(r:&[Value])
        ensures r@==self.history()
    {self.log.as_slice()}
    pub fn len(&self)->(r:usize)
        ensures r==self.history().len()
    {self.log.len()}
    pub fn is_empty(&self)->(r:bool)
        ensures r==(self.history().len()==0)
    {self.log.len()==0}
    pub fn get(&self,key:u32)->(r:Option<u64>)
        requires self.wf()
        ensures r==crate::kv::lookup(self.snapshot().state,key)
    {self.machine.get(key)}
    pub fn completed(&self,req:Request)->(r:Option<Response>)
        requires self.wf()
        ensures r==crate::kv::cached(self.snapshot().applied,req)
    {self.machine.completed(req)}
    pub fn has_completed(&self,id:RequestId)->(r:bool)
        requires self.wf()
        ensures r==crate::kv::has_id(self.snapshot().applied,id)
    {self.machine.has_completed(id)}

    /// Append only at the next index. Invalid command/index has no effect.
    pub fn commit(&mut self,slot:u64,value:Value)->(r:Commit)
        requires old(self).wf()
        ensures final(self).wf(),
            match r {
                Commit::WrongSlot=>slot!=old(self).history().len()
                    && final(self).history()==old(self).history() && final(self).snapshot()==old(self).snapshot(),
                Commit::InvalidCommand=>slot==old(self).history().len()
                    && (match value {Value::Command(c)=>request_spec(c).is_none(),_=>false})
                    && final(self).history()==old(self).history() && final(self).snapshot()==old(self).snapshot(),
                Commit::Applied(reply)=>slot==old(self).history().len()
                    && final(self).history()==old(self).history().push(value)
                    && apply_ok(old(self).snapshot(),final(self).snapshot(),value)
                    && match value {
                        Value::Empty=>reply.is_none(),
                        Value::Command(c)=>request_spec(c).is_some() && {
                            let req=request_spec(c).unwrap();
                            let response=if crate::kv::has_id(old(self).snapshot().applied,req.id) {
                                crate::kv::cached(old(self).snapshot().applied,req).unwrap()
                            } else {crate::kv::response_for(old(self).snapshot().state,req.operation)};
                            reply==Some((req.id,response))
                        },
                    },
            }
    {
        if slot!=self.log.len() as u64 {return Commit::WrongSlot;}
        let ghost before=self.snapshot();
        let ghost log=self.history();
        let ghost t=self.trace();
        let reply=match value {
            Value::Empty=>None,
            Value::Command(c)=>{
                let Some(req)=request_of(c) else {return Commit::InvalidCommand;};
                let response=self.machine.execute(req);
                Some((req.id,response))
            },
        };
        self.log.push(value);
        let ghost after=self.snapshot();
        let ghost u=t.push(after);
        proof {
            assert(apply_ok(before,after,value));
            assert(t.last()==before);
            assert forall|i:int|0<=i<self.history().len()
                implies #[trigger] apply_ok(u[i],u[i+1],self.history()[i]) by {
                if i<log.len() {
                    assert(u[i]==t[i] && u[i+1]==t[i+1]);
                    assert(self.history()[i]==log[i]);
                } else {
                    assert(i==log.len());
                    assert(u[i]==before && u[i+1]==after);
                    assert(self.history()[i]==value);
                }
            }
        }
        self.timeline=Ghost(u);
        Commit::Applied(reply)
    }
}
} // verus!

impl Default for Ledger {
    fn default() -> Self {
        Self::new()
    }
}
