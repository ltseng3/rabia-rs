//! Verified sequential KV storage. A simple linear-search vector is
//! intentional until the end-to-end refinement is established.
//! Tombstones preserve key uniqueness; space is O(distinct keys).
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
} // verus!

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}
