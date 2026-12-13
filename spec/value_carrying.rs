//! Relational value-carrying model: a binary projection plus actual payload
//! annotations. Unlike V1's ReturnRecord, decisions return payload directly.
//! Local origin guards are not global provenance or agreement assumptions.
#[path = "operational.rs"]
mod operational;
use operational::weak_mvc::*;
use operational::weak_mvc::sub;
use operational::{trace_ok, trace_valid};
use vstd::prelude::*;

verus! {

pub struct PayloadPhase {
    pub states: Row,
    pub votes: Row,
    pub decisions: Row,
}

pub struct ValueHistory {
    pub binary: History,
    pub payload: Seq<PayloadPhase>,
}

// Annotation None means no candidate (absent, Empty, or Unknown as
// distinguished by the binary row). Some(x) means actual payload x.
pub open spec fn matches(bits:Row, values:Row,n:int) -> bool {
    bits.len()==n && values.len()==n
    && forall|i:int| 0<=i<n ==> (#[trigger] values[i]).is_some()==(bits[i]==Some(1))
}
pub open spec fn origin(seen:Row, values:Row,v:int) -> bool {
    seen.len()==values.len()
    && exists|j:int| 0<=j<seen.len() && #[trigger] seen[j]==Some(1) && #[trigger] values[j]==Some(v)
}
pub open spec fn payload_phase_ok(p:Phase,x:PayloadPhase,n:int) -> bool {
    matches(p.states,x.states,n) && matches(p.votes,x.votes,n)
    && matches(p.decisions,x.decisions,n)
    && (forall|i:int| 0<=i<n && (#[trigger] x.votes[i]).is_some()
        ==> origin(p.state_seen[i],x.states,x.votes[i].unwrap()))
    && (forall|i:int| 0<=i<n && (#[trigger] x.decisions[i]).is_some()
        ==> origin(p.vote_seen[i],x.votes,x.decisions[i].unwrap()))
    && (forall|i:int| 0<=i<n && (#[trigger] p.decisions[i]).is_some()
        ==> p.vote_seen[i].len()==n && p.vote_seen[i][i]==p.votes[i])
}
pub open spec fn payload_init(h:ValueHistory) -> bool {
    forall|i:int| 0<=i<h.binary.n && (#[trigger] h.payload[0].states[i]).is_some()
        ==> count(h.binary.proposal_seen[i],h.payload[0].states[i].unwrap())>=q(h.binary.n)
}
pub open spec fn payload_advance(p:Phase,t:Phase,x:PayloadPhase,y:PayloadPhase,n:int) -> bool {
    (forall|i:int| 0<=i<n && (#[trigger] t.states[i]).is_some()
        ==> p.vote_seen[i].len()==n && p.vote_seen[i][i]==p.votes[i])
    && (forall|i:int| 0<=i<n && (#[trigger] y.states[i]).is_some()
        ==> if count(p.vote_seen[i],1)>0 {
            origin(p.vote_seen[i],x.votes,y.states[i].unwrap())
        } else {
            origin(p.state_seen[i],x.states,y.states[i].unwrap())
        })
}
pub open spec fn annotations_ok(h:ValueHistory) -> bool {
    h.payload.len()==h.binary.phases.len() && h.payload.len()>0
    && payload_init(h)
    && (forall|p:int| 0<=p<h.payload.len()
        ==> #[trigger] payload_phase_ok(h.binary.phases[p],h.payload[p],h.binary.n))
    && (forall|p:int| 0<=p && p+1<h.payload.len()
        ==> #[trigger] payload_advance(h.binary.phases[p],h.binary.phases[p+1],
                    h.payload[p],h.payload[p+1],h.binary.n))
}
pub open spec fn value_ok(h:ValueHistory) -> bool {
    valid_history(h.binary) && annotations_ok(h)
}
pub open spec fn supported(r:Row, proposals:Row,n:int) -> bool {
    r.len()==n && forall|i:int|0<=i<n && (#[trigger] r[i]).is_some()
        ==> count(proposals,r[i].unwrap())>=q(n)
}

proof fn supported_at(r:Row,proposals:Row,n:int,i:int,v:int)
    requires supported(r,proposals,n),0<=i<n,r[i]==Some(v)
    ensures count(proposals,v)>=q(n)
{
    reveal(supported);
}
proof fn origin_supported(seen:Row,r:Row,proposals:Row,n:int,v:int)
    requires origin(seen,r,v),supported(r,proposals,n)
    ensures count(proposals,v)>=q(n)
{
    let j=choose|j:int|0<=j<seen.len() && #[trigger] seen[j]==Some(1) && #[trigger] r[j]==Some(v);
    supported_at(r,proposals,n,j,v);
}
proof fn initial_payload_support(h:ValueHistory)
    requires value_ok(h)
    ensures supported(h.payload[0].states,h.binary.proposals,h.binary.n)
{
    let b=h.binary;
    let x=h.payload[0];
    assert(payload_phase_ok(b.phases[0],x,b.n));
    assert forall|i:int|0<=i<b.n && (#[trigger] x.states[i]).is_some()
        implies count(b.proposals,x.states[i].unwrap())>=q(b.n) by {
        assert(initial_ok(b));
        assert(b.phases[0].states[i]==Some(1));
        assert(quorum(b.proposal_seen[i],b.proposals,b.n));
        assert(count(b.proposal_seen[i],x.states[i].unwrap())>=q(b.n));
        mono(b.proposal_seen[i],b.proposals,x.states[i].unwrap());
    }
}
proof fn phase_payload_support(p:Phase,x:PayloadPhase,proposals:Row,n:int)
    requires payload_phase_ok(p,x,n),supported(x.states,proposals,n)
    ensures supported(x.votes,proposals,n),supported(x.decisions,proposals,n)
{
    assert forall|i:int|0<=i<n && (#[trigger] x.votes[i]).is_some()
        implies count(proposals,x.votes[i].unwrap())>=q(n) by {
        origin_supported(p.state_seen[i],x.states,proposals,n,x.votes[i].unwrap());
    }
    assert(supported(x.votes,proposals,n));
    assert forall|i:int|0<=i<n && (#[trigger] x.decisions[i]).is_some()
        implies count(proposals,x.decisions[i].unwrap())>=q(n) by {
        origin_supported(p.vote_seen[i],x.votes,proposals,n,x.decisions[i].unwrap());
    }
}
proof fn advance_payload_support(p:Phase,t:Phase,x:PayloadPhase,y:PayloadPhase,proposals:Row,n:int)
    requires payload_phase_ok(t,y,n),payload_advance(p,t,x,y,n),
        supported(x.states,proposals,n),supported(x.votes,proposals,n)
    ensures supported(y.states,proposals,n)
{
    assert forall|i:int|0<=i<n && (#[trigger] y.states[i]).is_some()
        implies count(proposals,y.states[i].unwrap())>=q(n) by {
        let v=y.states[i].unwrap();
        if count(p.vote_seen[i],1)>0 {
            origin_supported(p.vote_seen[i],x.votes,proposals,n,v);
        } else {
            origin_supported(p.state_seen[i],x.states,proposals,n,v);
        }
    }
}
pub proof fn phase_provenance(h:ValueHistory,p:int)
    requires value_ok(h),0<=p<h.payload.len()
    ensures
        supported(h.payload[p].states,h.binary.proposals,h.binary.n),
        supported(h.payload[p].votes,h.binary.proposals,h.binary.n),
        supported(h.payload[p].decisions,h.binary.proposals,h.binary.n)
    decreases p
{
    let b=h.binary;
    assert(payload_phase_ok(b.phases[p],h.payload[p],b.n));
    if p==0 {
        initial_payload_support(h);
    } else {
        let prev=p-1;
        phase_provenance(h,prev);
        assert(0<=prev && prev+1<h.payload.len());
        assert(payload_advance(b.phases[prev],b.phases[prev+1],h.payload[prev],h.payload[prev+1],b.n));
        advance_payload_support(b.phases[prev],b.phases[p],h.payload[prev],h.payload[p],b.proposals,b.n);
    }
    phase_payload_support(b.phases[p],h.payload[p],b.proposals,b.n);
}

// Local origin lemmas for the errata's coin branch. These do not assume that
// a candidate was retained: they derive the presence of a nonempty state.
pub proof fn unknown_state_contains_candidate(p:Phase,n:int,i:int)
    requires config(n),phase_ok(p,n),0<=i<n,p.votes[i]==Some(2)
    ensures exists|j:int|0<=j<n && #[trigger] p.state_seen[i][j]==Some(1)
{
    state_vote_evidence(p,n,i);
    let r=p.state_seen[i];
    assert(r.len()==n);
    if count(r,1)==0 {
        assert forall|j:int|0<=j<r.len() && (#[trigger] r[j]).is_some()
            implies r[j]==Some(0) by {
            assert(r[j].is_some());
            assert(r[j]==p.states[j]);
            assert(p.states[j].is_some());
            assert(0<=r[j].unwrap()<=1);
            if r[j]==Some(1) {
                count_at(r,j,1);
                assert(false);
            }
        }
        assert(locked(r,0));
        locked_count(r,0);
        assert(count(r,0)==q(n));
        assert(vote_rule(r,n)==0);
        assert(false);
    }
    count_bounds(r,1);
    count_witness(r,1);
}

pub proof fn all_unknown_own_vote(p:Phase,n:int,i:int)
    requires config(n),phase_ok(p,n),0<=i<n,p.votes[i].is_some(),
        quorum(p.vote_seen[i],p.votes,n),p.vote_seen[i][i]==p.votes[i],
        count(p.vote_seen[i],0)==0,count(p.vote_seen[i],1)==0
    ensures p.votes[i]==Some(2)
{
    let r=p.vote_seen[i];
    assert(r.len()==n);
    let v=p.votes[i].unwrap();
    assert(0<=v<=2);
    assert(r[i]==Some(v));
    if v!=2 {
        count_at(r,i,v);
        assert(false);
    }
}

pub proof fn coin_candidate_available(h:ValueHistory,p:int,i:int)
    requires value_ok(h),0<=p<h.payload.len(),0<=i<h.binary.n,
        h.binary.phases[p].votes[i].is_some(),
        quorum(h.binary.phases[p].vote_seen[i],h.binary.phases[p].votes,h.binary.n),
        h.binary.phases[p].vote_seen[i][i]==h.binary.phases[p].votes[i],
        count(h.binary.phases[p].vote_seen[i],0)==0,
        count(h.binary.phases[p].vote_seen[i],1)==0
    ensures exists|j:int|0<=j<h.binary.n
        && #[trigger] h.binary.phases[p].state_seen[i][j]==Some(1)
        && h.payload[p].states[j].is_some()
        && count(h.binary.proposals,h.payload[p].states[j].unwrap())>=q(h.binary.n)
{
    let b=h.binary;
    let phase=b.phases[p];
    let x=h.payload[p];
    assert(phase_ok(phase,b.n));
    assert(payload_phase_ok(phase,x,b.n));
    all_unknown_own_vote(phase,b.n,i);
    unknown_state_contains_candidate(phase,b.n,i);
    let j=choose|j:int|0<=j<b.n && #[trigger] phase.state_seen[i][j]==Some(1);
    state_vote_evidence(phase,b.n,i);
    assert(phase.state_seen[i][j].is_some());
    assert(phase.states[j]==Some(1));
    assert(x.states[j].is_some());
    phase_provenance(h,p);
    let v=x.states[j].unwrap();
    supported_at(x.states,b.proposals,b.n,j,v);
    assert(phase.state_seen[i][j]==Some(1) && x.states[j]==Some(v));
}

pub proof fn candidate_unique(proposals:Row,n:int,u:int,v:int)
    requires config(n),proposals.len()==n,count(proposals,u)>=q(n),count(proposals,v)>=q(n)
    ensures u==v
{
    if u!=v {
        distinct_counts(proposals,u,v);
        quorum_arithmetic(n);
        assert(false);
    }
}
pub proof fn value_agreement(h:ValueHistory,p:int,r:int,i:int,j:int)
    requires value_ok(h),0<=p<h.payload.len(),0<=r<h.payload.len(),
        0<=i<h.binary.n,0<=j<h.binary.n,
        h.binary.phases[p].decisions[i].is_some(),h.binary.phases[r].decisions[j].is_some()
    ensures h.payload[p].decisions[i]==h.payload[r].decisions[j]
{
    let b=h.binary;
    binary_agreement(b,p,r,i,j);
    assert(payload_phase_ok(b.phases[p],h.payload[p],b.n));
    assert(payload_phase_ok(b.phases[r],h.payload[r],b.n));
    let u=h.payload[p].decisions[i];
    let v=h.payload[r].decisions[j];
    if u.is_some() {
        assert(v.is_some());
        phase_provenance(h,p);
        phase_provenance(h,r);
        supported_at(h.payload[p].decisions,b.proposals,b.n,i,u.unwrap());
        supported_at(h.payload[r].decisions,b.proposals,b.n,j,v.unwrap());
        candidate_unique(b.proposals,b.n,u.unwrap(),v.unwrap());
    } else {
        assert(v.is_none());
    }
}

// Use the original trace induction for the binary projection. This theorem
// is still relational: the executable-to-annotation refinement is open.
pub proof fn theorem_projected_trace_safety(t:Seq<History>,k:int,h:ValueHistory,p:int,r:int,i:int,j:int)
    requires trace_ok(t),0<=k<t.len(),h.binary==t[k],annotations_ok(h),
        0<=p<h.payload.len(),0<=r<h.payload.len(),0<=i<h.binary.n,0<=j<h.binary.n,
        h.binary.phases[p].decisions[i].is_some(),h.binary.phases[r].decisions[j].is_some()
    ensures h.payload[p].decisions[i]==h.payload[r].decisions[j],
        h.payload[p].decisions[i].is_some() ==> count(h.binary.proposals,h.payload[p].decisions[i].unwrap())>=q(h.binary.n)
{
    trace_valid(t,k);
    value_agreement(h,p,r,i,j);
    phase_provenance(h,p);
    if h.payload[p].decisions[i].is_some() {
        supported_at(h.payload[p].decisions,h.binary.proposals,h.binary.n,i,h.payload[p].decisions[i].unwrap());
    }
}

} // verus!
fn main() {}
