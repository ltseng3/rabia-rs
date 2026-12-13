//! Shared executable round-2 rule. Verus checks this exact source; Cargo
//! compiles its erased Rust body. No separate algorithm is used in tests.
use vstd::prelude::*;

verus! {

/// An actual opaque 8-byte command, not a hash of a payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Command(pub u64);
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Value {
    Empty,
    Command(Command),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
pub open spec fn received_count(s:Seq<Option<Vote>>) -> nat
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
    match (a,b) {
        (Value::Empty,Value::Empty) => true,
        (Value::Command(x),Value::Command(y)) => x.0==y.0,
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

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    // Independent small-domain oracle: a row is an array indexed by sender.
    // In addition to valid quorums, exercise incomplete and contradictory rows.
    #[test]
    fn exhaustive_round_two_rows() {
        let alphabet = [
            None,
            Some(Vote::Unknown),
            Some(Vote::Known(Value::Empty)),
            Some(Vote::Known(Value::Command(Command(0)))),
            Some(Vote::Known(Value::Command(Command(1)))),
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
}
