//! Shared executable round-2 rule. Verus checks this exact source; Cargo
//! compiles its erased Rust body. No separate algorithm is used in tests.
use vstd::prelude::*;

verus! {

pub const MAX_BATCH:usize=128;
pub const MAX_BATCH_TAIL:usize=MAX_BATCH-1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct BatchItem {
    pub client:u64,
    pub sequence:u64,
    pub operation:u8,
    pub key:u32,
    pub value:u64,
}

/// Complete inline ordered batch, never a payload hash. First request and
/// proxy order are inline; unused tail entries are None.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Command {
    pub client:u64,
    pub sequence:u64,
    pub proxy_sequence:u64,
    pub proxy:u16,
    pub operation:u8,
    pub key:u32,
    pub value:u64,
    pub tail:[Option<BatchItem>;MAX_BATCH_TAIL],
}
impl Command {
    /// Test fixture, never used by the production request admission path.
    pub fn sample(v:u64) -> Self {
        Self {client:0,sequence:v,proxy_sequence:v,proxy:0,operation:1,key:0,value:v,tail:[None;MAX_BATCH_TAIL]}
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
pub enum Value {
    Empty,
    Command(Command),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
pub enum Vote {
    Known(Value),
    Unknown,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Resolution {
    Decide(Value),
    Advance(Value),
    AllUnknown,
    Conflict,
    InvalidQuorum,
}

pub open spec fn known_of(v:Option<Vote>) -> Option<Value> {
    match v {
        Some(Vote::Known(x)) => Some(x),
        _ => None,
    }
}
pub open spec fn received_count<T>(s:Seq<Option<T>>) -> nat
    decreases s.len()
{
    if s.len()==0 { 0 } else {
        received_count(s.drop_last()) + if s.last().is_some() { 1nat } else { 0nat }
    }
}
pub open spec fn known_count(s:Seq<Option<Vote>>) -> nat
    decreases s.len()
{
    if s.len()==0 { 0 } else {
        known_count(s.drop_last()) + if known_of(s.last()).is_some() { 1nat } else { 0nat }
    }
}
pub open spec fn known_present(s:Seq<Option<Vote>>,v:Value) -> bool {
    exists|i:int|0<=i<s.len() && #[trigger] known_of(s[i])==Some(v)
}
pub open spec fn known_agree(s:Seq<Option<Vote>>,v:Option<Value>) -> bool {
    forall|i:int|0<=i<s.len() && (#[trigger] known_of(s[i])).is_some() ==> known_of(s[i])==v
}
pub open spec fn conflicting(s:Seq<Option<Vote>>) -> bool {
    exists|i:int,j:int|0<=i<s.len() && 0<=j<s.len()
        && (#[trigger] known_of(s[i])).is_some() && (#[trigger] known_of(s[j])).is_some()
        && known_of(s[i])!=known_of(s[j])
}
pub open spec fn resolution_ok(s:Seq<Option<Vote>>,q:nat,r:Resolution) -> bool {
    match r {
        Resolution::Conflict => conflicting(s),
        Resolution::InvalidQuorum => q==0 || received_count(s)!=q,
        Resolution::AllUnknown => q>0 && received_count(s)==q && known_count(s)==0
            && known_agree(s,None),
        Resolution::Decide(v) => q>0 && received_count(s)==q && known_count(s)==q
            && known_present(s,v) && known_agree(s,Some(v)),
        Resolution::Advance(v) => q>0 && received_count(s)==q && 0<known_count(s)<q
            && known_present(s,v) && known_agree(s,Some(v)),
    }
}

fn same_value(a:Value,b:Value) -> (r:bool)
    ensures r==(a==b)
{
    value_eq(&a,&b)
}
fn value_eq(a:&Value,b:&Value) -> (r:bool)
    ensures r==(*a==*b)
{
    match (a,b) {
        (Value::Empty,Value::Empty) => true,
        (Value::Command(x),Value::Command(y)) => x.exact_eq(y),
        _ => false,
    }
}

proof fn prefix_counts(s:Seq<Option<Vote>>,i:int)
    requires 0<=i<s.len()
    ensures received_count(s.take(i+1))==received_count(s.take(i))+
            if s[i].is_some() {1nat} else {0nat},
        known_count(s.take(i+1))==known_count(s.take(i))+
            if known_of(s[i]).is_some() {1nat} else {0nat}
{
    assert(s.take(i+1).drop_last() =~= s.take(i));
    assert(s.take(i+1).last()==s[i]);
    reveal_with_fuel(received_count,2);
    reveal_with_fuel(known_count,2);
}

/// Resolve a frozen, sender-indexed vote row. Every result has a precise
/// semantic contract, including malformed input. No preconditions are
/// assumed about the count reported by the surrounding collector.
pub fn resolve_votes(votes:&[Option<Vote>],q:usize) -> (r:Resolution)
    ensures resolution_ok(votes@,q as nat,r)
{
    let mut i=0usize;
    let mut received=0usize;
    let mut count=0usize;
    let mut first:Option<Value>=None;
    proof {
        assert(votes@.take(0).len()==0);
        reveal(received_count);
        reveal(known_count);
    }
    while i<votes.len()
        invariant
            i<=votes.len(),count<=received<=i,
            received_count(votes@.take(i as int))==received,
            known_count(votes@.take(i as int))==count,
            first.is_some()==(count>0),
            forall|j:int|0<=j<i && (#[trigger] known_of(votes@[j])).is_some()
                ==> known_of(votes@[j])==first,
            first.is_some() ==> exists|j:int|0<=j<i && #[trigger] known_of(votes@[j])==first,
        decreases votes.len()-i
    {
        let ghost old_first=first;
        let entry=votes[i];
        if entry.is_some() {
            received+=1;
        }
        if let Some(Vote::Known(value))=entry {
            if let Some(previous)=first {
                if !same_value(previous,value) {
                    proof {
                        let j=choose|j:int|0<=j<i && #[trigger] known_of(votes@[j])==old_first;
                        assert(known_of(votes@[i as int])==Some(value));
                        assert(known_of(votes@[j])==Some(previous));
                        assert(conflicting(votes@));
                    }
                    return Resolution::Conflict;
                }
            } else {
                first=Some(value);
            }
            count+=1;
        }
        proof {
            prefix_counts(votes@,i as int);
            assert forall|j:int|0<=j<i+1 && (#[trigger] known_of(votes@[j])).is_some()
                implies known_of(votes@[j])==first by {
                if j==i {
                    assert(known_of(votes@[j])==known_of(entry));
                } else {
                    assert(j<i);
                    assert(known_of(votes@[j])==old_first);
                    assert(old_first.is_some());
                    assert(first==old_first);
                }
            }
            if first.is_some() {
                if old_first.is_some() {
                    let j=choose|j:int|0<=j<i && #[trigger] known_of(votes@[j])==old_first;
                    assert(first==old_first);
                    assert(0<=j<i+1 && known_of(votes@[j])==first);
                } else {
                    assert(known_of(votes@[i as int])==first);
                }
                assert(exists|j:int|0<=j<i+1 && #[trigger] known_of(votes@[j])==first);
            }
        }
        i+=1;
    }
    proof {
        assert(votes@.take(i as int) =~= votes@);
    }
    if q==0 || received!=q {
        return Resolution::InvalidQuorum;
    }
    match first {
        None => {
            assert(known_agree(votes@,None));
            Resolution::AllUnknown
        }
        Some(v) => {
            assert(known_present(votes@,v));
            assert(known_agree(votes@,Some(v)));
            if count==q { Resolution::Decide(v) } else { Resolution::Advance(v) }
        }
    }
}


// Equality on the actual small, inline payloads is verified, rather than
// delegated to an arbitrary PartialEq implementation.
pub trait ExactEq: Sized {
    fn exact_eq(&self, other:&Self) -> (r:bool)
        ensures r==(*self==*other);
}
fn item_eq(a:Option<BatchItem>,b:Option<BatchItem>)->(r:bool)
    ensures r==(a==b)
{
    match (a,b) {
        (None,None)=>true,
        (Some(x),Some(y))=>x.client==y.client && x.sequence==y.sequence
            && x.operation==y.operation && x.key==y.key && x.value==y.value,
        _=>false,
    }
}
fn tail_eq(a:&[Option<BatchItem>;MAX_BATCH_TAIL],b:&[Option<BatchItem>;MAX_BATCH_TAIL])->(r:bool)
    ensures r==(*a==*b)
{
    let mut i=0usize;
    while i<MAX_BATCH_TAIL
        invariant i<=MAX_BATCH_TAIL,forall|j:int|0<=j<i ==> #[trigger] a@[j]==b@[j]
        decreases MAX_BATCH_TAIL-i
    {
        if !item_eq(a[i],b[i]) {
            assert(a@[i as int]!=b@[i as int]);
            return false;
        }
        i+=1;
    }
    assert(a@ =~= b@);
    assert(*a==*b);
    true
}
impl ExactEq for Command {
    fn exact_eq(&self,other:&Self) -> (r:bool) {
        self.client==other.client && self.sequence==other.sequence
        && self.proxy_sequence==other.proxy_sequence && self.proxy==other.proxy
        && self.operation==other.operation && self.key==other.key && self.value==other.value
        && tail_eq(&self.tail,&other.tail)
    }
}
impl ExactEq for Value {
    fn exact_eq(&self,other:&Self) -> (r:bool) { value_eq(self,other) }
}
impl ExactEq for Vote {
    fn exact_eq(&self,other:&Self) -> (r:bool) {
        match (self,other) {
            (Vote::Unknown,Vote::Unknown) => true,
            (Vote::Known(a),Vote::Known(b)) => value_eq(a,b),
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Uniform<T> {
    Unanimous(T),
    Mixed,
    InvalidQuorum,
}
pub open spec fn present_value<T>(s:Seq<Option<T>>,v:T) -> bool {
    exists|i:int|0<=i<s.len() && #[trigger] s[i]==Some(v)
}
pub open spec fn all_equal<T>(s:Seq<Option<T>>,v:Option<T>) -> bool {
    forall|i:int|0<=i<s.len() && (#[trigger] s[i]).is_some() ==> s[i]==v
}
pub open spec fn mixed_values<T>(s:Seq<Option<T>>) -> bool {
    exists|i:int,j:int|0<=i<s.len() && 0<=j<s.len()
        && (#[trigger] s[i]).is_some() && (#[trigger] s[j]).is_some() && s[i]!=s[j]
}
pub open spec fn uniform_ok<T>(s:Seq<Option<T>>,q:nat,r:Uniform<T>) -> bool {
    match r {
        Uniform::InvalidQuorum => q==0 || received_count(s)!=q,
        Uniform::Mixed => q>0 && received_count(s)==q && mixed_values(s),
        Uniform::Unanimous(v) => q>0 && received_count(s)==q
            && present_value(s,v) && all_equal(s,Some(v)),
    }
}

proof fn count_prefix<T>(s:Seq<Option<T>>,i:int)
    requires 0<=i<s.len()
    ensures received_count(s.take(i+1))==received_count(s.take(i))+
        if s[i].is_some() {1nat} else {0nat}
{
    assert(s.take(i+1).drop_last() =~= s.take(i));
    assert(s.take(i+1).last()==s[i]);
    reveal_with_fuel(received_count,2);
}

pub open spec fn owned_ref<T>(r:Option<&T>) -> Option<T> {
    match r {Some(v)=>Some(*v),None=>None}
}
pub open spec fn owned_uniform<T>(r:Uniform<&T>) -> Uniform<T> {
    match r {
        Uniform::InvalidQuorum=>Uniform::InvalidQuorum,
        Uniform::Mixed=>Uniform::Mixed,
        Uniform::Unanimous(v)=>Uniform::Unanimous(*v),
    }
}

/// For exactly q distinct sender entries, a q-majority is unanimity.
/// Invalid cardinality is reported even when the row is mixed.
pub fn uniform_ref<'a,T: ExactEq>(entries:&'a [Option<T>],q:usize) -> (r:Uniform<&'a T>)
    ensures uniform_ok(entries@,q as nat,owned_uniform(r))
{
    let mut i=0usize;
    let mut count=0usize;
    let mut first:Option<&T>=None;
    let mut mixed=false;
    proof { reveal(received_count); }
    while i<entries.len()
        invariant i<=entries.len(),count<=i,
            received_count(entries@.take(i as int))==count,
            first.is_some()==(count>0),
            first.is_some() ==> exists|j:int|0<=j<i && #[trigger] entries@[j]==owned_ref(first),
            !mixed ==> forall|j:int|0<=j<i && (#[trigger] entries@[j]).is_some()
                ==> entries@[j]==owned_ref(first),
            mixed ==> exists|j:int,k:int|0<=j<i && 0<=k<i
                && (#[trigger] entries@[j]).is_some() && (#[trigger] entries@[k]).is_some()
                && entries@[j]!=entries@[k],
        decreases entries.len()-i
    {
        let ghost old_first=owned_ref(first);
        let ghost old_mixed=mixed;
        let e=&entries[i];
        if let Some(value)=e {
            count+=1;
            if let Some(previous)=first {
                if !previous.exact_eq(value) {
                    mixed=true;
                    proof {
                        let j=choose|j:int|0<=j<i && #[trigger] entries@[j]==old_first;
                        assert(entries@[i as int]==Some(*value));
                        assert(entries@[j]==Some(*previous));
                        assert(exists|j:int,k:int|0<=j<i+1 && 0<=k<i+1
                            && (#[trigger] entries@[j]).is_some() && (#[trigger] entries@[k]).is_some()
                            && entries@[j]!=entries@[k]);
                    }
                }
            } else {
                first=Some(value);
            }
        }
        proof {
            count_prefix(entries@,i as int);
            if first.is_some() {
                if old_first.is_some() {
                    let j=choose|j:int|0<=j<i && #[trigger] entries@[j]==old_first;
                    assert(owned_ref(first)==old_first);
                    assert(0<=j<i+1 && entries@[j]==owned_ref(first));
                } else {
                    assert(entries@[i as int]==owned_ref(first));
                }
                assert(exists|j:int|0<=j<i+1 && #[trigger] entries@[j]==owned_ref(first));
            }
            if !mixed {
                assert forall|j:int|0<=j<i+1 && (#[trigger] entries@[j]).is_some()
                    implies entries@[j]==owned_ref(first) by {
                    if j==i { assert(entries@[j]==*e); }
                    else {
                        assert(!old_mixed);
                        assert(entries@[j]==old_first);
                        assert(old_first.is_some());
                        assert(owned_ref(first)==old_first);
                    }
                }
            } else if old_mixed {
                let (j,k)=choose|j:int,k:int|0<=j<i && 0<=k<i
                    && (#[trigger] entries@[j]).is_some() && (#[trigger] entries@[k]).is_some()
                    && entries@[j]!=entries@[k];
                assert(0<=j<i+1 && 0<=k<i+1);
                assert(exists|j:int,k:int|0<=j<i+1 && 0<=k<i+1
                    && (#[trigger] entries@[j]).is_some() && (#[trigger] entries@[k]).is_some()
                    && entries@[j]!=entries@[k]);
            }
        }
        i+=1;
    }
    proof { assert(entries@.take(i as int) =~= entries@); }
    if q==0 || count!=q { return Uniform::InvalidQuorum; }
    if mixed {
        assert(mixed_values(entries@));
        return Uniform::Mixed;
    }
    match first {
        Some(v) => {
            assert(present_value(entries@,*v));
            assert(all_equal(entries@,Some(*v)));
            Uniform::Unanimous(v)
        }
        None => {
            // q>0 and count==q exclude this branch.
            assert(false);
            Uniform::InvalidQuorum
        }
    }
}

/// Compatibility wrapper: only the unanimous winner is copied.
pub fn uniform<T: ExactEq + Copy>(entries:&[Option<T>],q:usize) -> (r:Uniform<T>)
    ensures uniform_ok(entries@,q as nat,r)
{
    match uniform_ref(entries,q) {
        Uniform::InvalidQuorum=>Uniform::InvalidQuorum,
        Uniform::Mixed=>Uniform::Mixed,
        Uniform::Unanimous(v)=>Uniform::Unanimous(*v),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
pub enum Candidate {
    Unique(Option<Command>),
    Conflict,
}
pub open spec fn command_of(v:Option<Value>) -> Option<Command> {
    match v { Some(Value::Command(c))=>Some(c), _=>None }
}
pub open spec fn candidate_ok(s:Seq<Option<Value>>,r:Candidate) -> bool {
    match r {
        Candidate::Conflict => exists|i:int,j:int|0<=i<s.len() && 0<=j<s.len()
            && (#[trigger] command_of(s[i])).is_some() && (#[trigger] command_of(s[j])).is_some()
            && command_of(s[i])!=command_of(s[j]),
        Candidate::Unique(c) =>
            (forall|i:int|0<=i<s.len() && (#[trigger] command_of(s[i])).is_some()
                ==> command_of(s[i])==c)
            && (c.is_some() ==> exists|i:int|0<=i<s.len() && #[trigger] command_of(s[i])==c),
    }
}

/// Retain a genuine candidate from the exact frozen STATE row; conflicting
/// command values are an error, not a choice to invent another candidate.
pub fn find_candidate(states:&[Option<Value>]) -> (r:Candidate)
    ensures candidate_ok(states@,r)
{
    let mut i=0usize;
    let mut candidate:Option<Command>=None;
    while i<states.len()
        invariant i<=states.len(),
            forall|j:int|0<=j<i && (#[trigger] command_of(states@[j])).is_some()
                ==> command_of(states@[j])==candidate,
            candidate.is_some() ==> exists|j:int|0<=j<i && #[trigger] command_of(states@[j])==candidate,
        decreases states.len()-i
    {
        let ghost old_candidate=candidate;
        let e=states[i];
        if let Some(Value::Command(value))=e {
            if let Some(previous)=candidate {
                if !previous.exact_eq(&value) {
                    proof {
                        let j=choose|j:int|0<=j<i && #[trigger] command_of(states@[j])==old_candidate;
                        assert(command_of(states@[i as int])==Some(value));
                        assert(command_of(states@[j])==Some(previous));
                        assert(candidate_ok(states@,Candidate::Conflict));
                    }
                    return Candidate::Conflict;
                }
            } else {
                candidate=Some(value);
            }
        }
        proof {
            assert forall|j:int|0<=j<i+1 && (#[trigger] command_of(states@[j])).is_some()
                implies command_of(states@[j])==candidate by {
                if j==i { assert(command_of(states@[j])==command_of(e)); }
                else {
                    assert(command_of(states@[j])==old_candidate);
                    assert(old_candidate.is_some());
                    assert(candidate==old_candidate);
                }
            }
            if candidate.is_some() {
                if old_candidate.is_some() {
                    let j=choose|j:int|0<=j<i && #[trigger] command_of(states@[j])==old_candidate;
                    assert(candidate==old_candidate);
                    assert(0<=j<i+1 && command_of(states@[j])==candidate);
                } else {
                    assert(command_of(states@[i as int])==candidate);
                }
                assert(exists|j:int|0<=j<i+1 && #[trigger] command_of(states@[j])==candidate);
            }
        }
        i+=1;
    }
    Candidate::Unique(candidate)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
pub enum StateResolution {
    Vote { vote:Vote, candidate:Option<Command> },
    Conflict,
    InvalidQuorum,
}
pub open spec fn state_resolution_ok(s:Seq<Option<Value>>,q:nat,r:StateResolution) -> bool {
    match r {
        StateResolution::InvalidQuorum => q==0 || received_count(s)!=q,
        StateResolution::Conflict => candidate_ok(s,Candidate::Conflict),
        StateResolution::Vote{vote,candidate} => q>0 && received_count(s)==q
            && candidate_ok(s,Candidate::Unique(candidate))
            && match vote {
                Vote::Known(v)=>present_value(s,v) && all_equal(s,Some(v)),
                Vote::Unknown=>mixed_values(s) && candidate.is_some(),
            },
    }
}

pub fn resolve_states(states:&[Option<Value>],q:usize) -> (r:StateResolution)
    ensures state_resolution_ok(states@,q as nat,r)
{
    let u=uniform(states,q);
    if let Uniform::InvalidQuorum=u {
        return StateResolution::InvalidQuorum;
    }
    match find_candidate(states) {
        Candidate::Conflict => StateResolution::Conflict,
        Candidate::Unique(candidate) => {
            match u {
                Uniform::InvalidQuorum => StateResolution::InvalidQuorum,
                Uniform::Unanimous(v) => StateResolution::Vote { vote:Vote::Known(v),candidate },
                Uniform::Mixed => {
                    proof {
                        if candidate.is_none() {
                            let (i,j)=choose|i:int,j:int|0<=i<states@.len() && 0<=j<states@.len()
                                && (#[trigger] states@[i]).is_some() && (#[trigger] states@[j]).is_some()
                                && states@[i]!=states@[j];
                            assert(command_of(states@[i]).is_none());
                            assert(command_of(states@[j]).is_none());
                            assert(states@[i]==Some(Value::Empty));
                            assert(states@[j]==Some(Value::Empty));
                            assert(false);
                        }
                    }
                    StateResolution::Vote { vote:Vote::Unknown,candidate }
                }
            }
        }
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_uniform_accepts_noncopy_values() {
        #[derive(Debug, Eq, PartialEq)]
        struct Owned(Vec<u8>);
        impl ExactEq for Owned {
            fn exact_eq(&self, other: &Self) -> bool {
                self.0 == other.0
            }
        }

        let row = [Some(Owned(vec![0, 255])), None, Some(Owned(vec![0, 255]))];
        assert_eq!(
            uniform_ref(&row, 2),
            Uniform::Unanimous(row[0].as_ref().unwrap())
        );
        assert_eq!(uniform_ref(&row, 3), Uniform::InvalidQuorum);
        let mixed = [Some(Owned(vec![0, 255])), Some(Owned(vec![0, 254]))];
        assert_eq!(uniform_ref(&mixed, 2), Uniform::Mixed);
    }

    // Independent small-domain oracle: a row is an array indexed by sender.
    // In addition to valid quorums, exercise incomplete and contradictory rows.
    #[test]
    fn exhaustive_round_two_rows() {
        let alphabet = [
            None,
            Some(Vote::Unknown),
            Some(Vote::Known(Value::Empty)),
            Some(Vote::Known(Value::Command(Command::sample(0)))),
            Some(Vote::Known(Value::Command(Command::sample(1)))),
        ];
        let mut cases = 0usize;
        for n in 1..=5usize {
            for mut code in 0..alphabet.len().pow(n as u32) {
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    row.push(alphabet[code % alphabet.len()]);
                    code /= alphabet.len();
                }
                let present = row.iter().flatten().count();
                let known: Vec<_> = row
                    .iter()
                    .filter_map(|v| match v {
                        Some(Vote::Known(value)) => Some(*value),
                        _ => None,
                    })
                    .collect();
                for q in 0..=n + 1 {
                    let expected = if known.windows(2).any(|pair| pair[0] != pair[1]) {
                        Resolution::Conflict
                    } else if q == 0 || present != q {
                        Resolution::InvalidQuorum
                    } else if known.is_empty() {
                        Resolution::AllUnknown
                    } else if known.len() == q {
                        Resolution::Decide(known[0])
                    } else {
                        Resolution::Advance(known[0])
                    };
                    assert_eq!(resolve_votes(&row, q), expected, "{row:?}, q={q}");
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 26_365);
    }

    #[test]
    fn exhaustive_state_rows() {
        let alphabet = [
            None,
            Some(Value::Empty),
            Some(Value::Command(Command::sample(0))),
            Some(Value::Command(Command::sample(1))),
        ];
        let mut cases = 0usize;
        for n in 1..=5usize {
            for mut code in 0..alphabet.len().pow(n as u32) {
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    row.push(alphabet[code % alphabet.len()]);
                    code /= alphabet.len();
                }
                let present: Vec<_> = row.iter().flatten().copied().collect();
                let commands: Vec<_> = present
                    .iter()
                    .filter_map(|value| match value {
                        Value::Command(c) => Some(*c),
                        Value::Empty => None,
                    })
                    .collect();
                for q in 0..=n + 1 {
                    let expected = if q == 0 || present.len() != q {
                        StateResolution::InvalidQuorum
                    } else if commands.windows(2).any(|pair| pair[0] != pair[1]) {
                        StateResolution::Conflict
                    } else {
                        let vote = if present.windows(2).all(|pair| pair[0] == pair[1]) {
                            Vote::Known(present[0])
                        } else {
                            Vote::Unknown
                        };
                        StateResolution::Vote {
                            vote,
                            candidate: commands.first().copied(),
                        }
                    };
                    assert_eq!(resolve_states(&row, q), expected, "{row:?}, q={q}");
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 9_100);
    }

    #[test]
    fn exhaustive_proposal_rows() {
        let alphabet = [None, Some(Command::sample(0)), Some(Command::sample(1))];
        let mut cases = 0usize;
        for n in 1..=5usize {
            for mut code in 0..alphabet.len().pow(n as u32) {
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    row.push(alphabet[code % alphabet.len()]);
                    code /= alphabet.len();
                }
                let present: Vec<_> = row.iter().flatten().copied().collect();
                for q in 0..=n + 1 {
                    let expected = if q == 0 || present.len() != q {
                        Uniform::InvalidQuorum
                    } else if present.windows(2).all(|pair| pair[0] == pair[1]) {
                        Uniform::Unanimous(present[0])
                    } else {
                        Uniform::Mixed
                    };
                    assert_eq!(uniform(&row, q), expected, "{row:?}, q={q}");
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 2_367);
    }
}
