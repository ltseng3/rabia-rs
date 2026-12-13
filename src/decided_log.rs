//! Append-only ordered decisions, separate from the application cursor.
//! Authenticity of input decisions is the ordering owner's obligation.
use crate::rules::Value;
use vstd::prelude::*;

verus! {
pub struct DecidedLog {
    entries:Vec<Value>,
}
impl DecidedLog {
    pub closed spec fn view(&self)->Seq<Value>{self.entries@}
    pub fn new()->(r:Self)
        ensures r.view().len()==0
    {Self{entries:Vec::new()}}
    pub fn len(&self)->(r:usize)
        ensures r==self.view().len()
    {self.entries.len()}
    pub fn is_empty(&self)->(r:bool)
        ensures r==(self.view().len()==0)
    {self.entries.is_empty()}
    pub fn as_slice(&self)->(r:&[Value])
        ensures r@==self.view()
    {self.entries.as_slice()}
    pub fn append(&mut self,slot:u64,value:Value)->(r:bool)
        ensures r==(slot==old(self).view().len()),
            final(self).view()==if r {old(self).view().push(value)}else{old(self).view()}
    {
        if slot!=self.entries.len() as u64 {return false;}
        self.entries.push(value);
        true
    }
}
} // verus!
