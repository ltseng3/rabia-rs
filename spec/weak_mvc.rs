//! V1 candidate: a sender-indexed, finite-history specification of Weak-MVC.
//! Phase index 0 here is paper phase 1. Specification/proof code only.
//! Initial CI: 22 verified, 6 errors. This revision attempts proof-only repairs.
use vstd::prelude::*;

verus! {

// A row is indexed by replica ID. None = not sent / not observed.
// The alphabet is {0,1} for State and {0,1,2} for Vote; 2 means '?'.
// Proposal values are arbitrary mathematical integers (opaque identities).
pub type Row = Seq<Option<int>>;

pub open spec fn q(n: int) -> int { (n + 1) / 2 }
pub open spec fn config(n: int) -> bool { n > 0 && n % 2 == 1 }

pub open spec fn count(r: Row, v: int) -> int
    decreases r.len()
{
    if r.len() == 0 { 0 } else {
        count(r.drop_last(), v) + if r.last() == Some(v) { 1int } else { 0int }
    }
}

pub open spec fn present(r: Row) -> int
    decreases r.len()
{
    if r.len() == 0 { 0 } else {
        present(r.drop_last()) + if r.last().is_some() { 1int } else { 0int }
    }
}

pub open spec fn sub(received: Row, sent: Row) -> bool {
    received.len() == sent.len() && forall|i: int|
        0 <= i < received.len() && #[trigger] received[i].is_some()
            ==> received[i] == sent[i]
}

pub open spec fn locked(r: Row, v: int) -> bool {
    forall|i: int| 0 <= i < r.len() && (#[trigger] r[i]).is_some()
        ==> r[i] == Some(v)
}

pub open spec fn alphabet(r: Row, max: int) -> bool {
    forall|i: int| 0 <= i < r.len() && #[trigger] r[i].is_some()
        ==> 0 <= r[i].unwrap() <= max
}

pub open spec fn quorum(received: Row, sent: Row, n: int) -> bool {
    sub(received, sent) && present(received) == q(n)
}

pub open spec fn majority(r: Row, n: int) -> bool {
    exists|v: int| #[trigger] count(r, v) >= q(n)
}

pub open spec fn vote_rule(r: Row, n: int) -> int {
    if count(r, 0) >= q(n) { 0 }
    else if count(r, 1) >= q(n) { 1 } else { 2 }
}

pub open spec fn decide_rule(r: Row, n: int) -> Option<int> {
    if count(r, 0) >= q(n) { Some(0) }
    else if count(r, 1) >= q(n) { Some(1) } else { None }
}

pub open spec fn advance_rule(r: Row, coin: bool) -> int {
    if count(r, 0) > 0 { 0 }
    else if count(r, 1) > 0 { 1 }
    else if coin { 1 } else { 0 }
}

pub struct Phase {
    pub states: Row,
    pub votes: Row,
    pub decisions: Row,
    pub state_seen: Seq<Row>,
    pub vote_seen: Seq<Row>,
    pub coin: bool,
}

pub struct ReturnRecord {
    pub replica: int,
    pub phase: int,
    pub value: Option<int>, // None is an actual empty-slot return
    pub proposal_evidence: Row,
}

pub struct History {
    pub n: int,
    pub proposals: Row,
    pub proposal_seen: Seq<Row>,
    pub phases: Seq<Phase>,
    pub returns: Seq<ReturnRecord>,
}

pub open spec fn initial_ok(h: History) -> bool {
    h.proposals.len() == h.n && h.proposal_seen.len() == h.n
    && h.phases.len() > 0 && h.phases[0].states.len() == h.n
    && forall|i: int| 0 <= i < h.n && (#[trigger] h.phases[0].states[i]).is_some()
        ==> h.proposals[i].is_some()
            && quorum(h.proposal_seen[i], h.proposals, h.n)
            && h.phases[0].states[i] == Some(if majority(h.proposal_seen[i], h.n) { 1 } else { 0 })
}

pub open spec fn phase_ok(p: Phase, n: int) -> bool {
    p.states.len() == n && p.votes.len() == n && p.decisions.len() == n
    && p.state_seen.len() == n && p.vote_seen.len() == n
    && alphabet(p.states, 1) && alphabet(p.votes, 2) && alphabet(p.decisions, 1)
    && (forall|i: int| 0 <= i < n && (#[trigger] p.votes[i]).is_some()
        ==> p.states[i].is_some() && quorum(p.state_seen[i], p.states, n)
            && p.votes[i] == Some(vote_rule(p.state_seen[i], n)))
    && (forall|i: int| 0 <= i < n && #[trigger] p.decisions[i].is_some()
        ==> p.votes[i].is_some() && quorum(p.vote_seen[i], p.votes, n)
            && p.decisions[i] == decide_rule(p.vote_seen[i], n))
}

pub open spec fn advance_ok(p: Phase, next: Phase, n: int) -> bool {
    next.states.len() == n && p.votes.len() == n && p.decisions.len() == n && p.vote_seen.len() == n
    && forall|i: int| 0 <= i < n && #[trigger] next.states[i].is_some()
        ==> p.votes[i].is_some() && p.decisions[i].is_none()
            && quorum(p.vote_seen[i], p.votes, n)
            && decide_rule(p.vote_seen[i], n).is_none()
            && next.states[i] == Some(advance_rule(p.vote_seen[i], p.coin))
}

pub open spec fn return_ok(h: History, r: ReturnRecord) -> bool {
    0 <= r.phase < h.phases.len() && 0 <= r.replica < h.n
    && if r.value.is_some() {
        h.phases[r.phase].decisions[r.replica] == Some(1)
        && sub(r.proposal_evidence, h.proposals)
        && count(r.proposal_evidence, r.value.unwrap()) >= q(h.n)
    } else { h.phases[r.phase].decisions[r.replica] == Some(0) }
}

// A partial history allows crashed/stalled replicas, independently chosen receive
// quorums and incomplete phases. No globally synchronous phase barrier.
// No safety property is included as a premise here.
pub open spec fn valid_history(h: History) -> bool {
    config(h.n) && initial_ok(h)
    && (forall|p: int| 0 <= p < h.phases.len() ==> #[trigger] phase_ok(h.phases[p], h.n))
    && (forall|p: int| 0 <= p && p + 1 < h.phases.len()
        ==> #[trigger] advance_ok(h.phases[p], h.phases[p+1], h.n))
    && (forall|i: int| 0 <= i < h.returns.len() ==> #[trigger] return_ok(h, h.returns[i]))
}

// ---------- Cardinality lemmas over sender-indexed rows ----------

pub proof fn count_bounds(r: Row, v: int)
    ensures 0 <= count(r,v) <= present(r) <= r.len()
    decreases r.len()
{
    if r.len() > 0 {
        count_bounds(r.drop_last(), v);
        reveal_with_fuel(count, 2);
        reveal_with_fuel(present, 2);
    } else { reveal(count); reveal(present); }
}

proof fn sub_prefix(a: Row, b: Row)
    requires sub(a,b), a.len() > 0
    ensures sub(a.drop_last(), b.drop_last())
{
    assert forall|i: int| 0 <= i < a.drop_last().len() && #[trigger] a.drop_last()[i].is_some()
        implies a.drop_last()[i] == b.drop_last()[i] by {
        assert(a.drop_last()[i] == a[i]);
        assert(b.drop_last()[i] == b[i]);
    }
}

pub proof fn mono(a: Row, b: Row, v: int)
    requires sub(a,b)
    ensures count(a,v) <= count(b,v)
    decreases a.len()
{
    if a.len() > 0 {
        sub_prefix(a,b);
        mono(a.drop_last(), b.drop_last(), v);
        if a.last() == Some(v) {
            let k = a.len() as int - 1;
            assert(a[k] == a.last());
            assert(a[k].is_some());
            assert(a[k] == b[k]);
            assert(b[k] == b.last());
        }
        reveal_with_fuel(count, 2);
    } else { reveal(count); }
}

pub proof fn distinct_counts(r: Row, a: int, b: int)
    requires a != b
    ensures count(r,a) + count(r,b) <= r.len()
    decreases r.len()
{
    if r.len() > 0 { distinct_counts(r.drop_last(),a,b); reveal_with_fuel(count,2); }
    else { reveal(count); }
}

proof fn overlap_bound(sent: Row, observed: Row, v: int)
    requires sub(observed,sent)
    ensures count(sent,v) + present(observed) <= sent.len() + count(observed,v)
    decreases sent.len()
{
    if sent.len() > 0 {
        sub_prefix(observed,sent);
        overlap_bound(sent.drop_last(),observed.drop_last(),v);
        if observed.last().is_some() {
            assert(observed[observed.len() as int - 1] == sent[sent.len() as int - 1]);
        }
        reveal_with_fuel(count,2); reveal_with_fuel(present,2);
    } else { reveal(count); reveal(present); }
}

pub proof fn count_at(r: Row, i: int, v: int)
    requires 0 <= i < r.len(), r[i] == Some(v)
    ensures count(r,v) > 0
    decreases r.len()
{
    if i == r.len() as int - 1 { count_bounds(r.drop_last(),v); }
    else { assert(r.drop_last()[i] == r[i]); count_at(r.drop_last(),i,v); }
    reveal_with_fuel(count,2);
}

pub proof fn count_witness(r: Row, v: int)
    requires count(r,v) > 0
    ensures exists|i:int| 0 <= i < r.len() && #[trigger] r[i] == Some(v)
    decreases r.len()
{
    if r.len() == 0 { reveal(count); assert(false); }
    else if r.last() == Some(v) { assert(r[r.len() as int-1] == Some(v)); }
    else {
        reveal_with_fuel(count,2);
        count_witness(r.drop_last(),v);
        let i = choose|i:int| 0 <= i < r.drop_last().len() && #[trigger] r.drop_last()[i] == Some(v);
        assert(r[i] == r.drop_last()[i]);
    }
}

pub proof fn locked_count(r: Row, v: int)
    requires locked(r,v)
    ensures count(r,v) == present(r)
    decreases r.len()
{
    if r.len() > 0 {
        assert forall|i:int| 0 <= i < r.drop_last().len() && #[trigger] r.drop_last()[i].is_some()
            implies r.drop_last()[i] == Some(v) by { assert(r.drop_last()[i] == r[i]); }
        locked_count(r.drop_last(),v);
        if r.last().is_some() { assert(r[r.len() as int - 1] == Some(v)); }
        reveal_with_fuel(count,2); reveal_with_fuel(present,2);
    } else { reveal(count); reveal(present); }
}

proof fn locked_at(r: Row, i: int, v: int)
    requires locked(r,v), 0 <= i < r.len(), r[i].is_some()
    ensures r[i] == Some(v)
{
    reveal(locked);
}

proof fn locked_sub(a: Row,b: Row,v: int)
    requires sub(a,b), locked(b,v)
    ensures locked(a,v)
{
    assert forall|i:int| 0 <= i < a.len() && #[trigger] a[i].is_some()
        implies a[i] == Some(v) by { assert(a[i] == b[i]); }
}

pub proof fn quorum_arithmetic(n:int)
    requires config(n)
    ensures q(n) > 0, 2*q(n) > n
{ assert(n == 2*(n/2)+1); }

// ---------- Protocol proof lemmas ----------

// Eliminate the quantified round-one invariant at a concrete sender index.
// The trigger on the indexed vote, rather than is_some(), also works when
// the caller knows the entire Option value.
pub proof fn initial_evidence(h:History,i:int)
    requires initial_ok(h), 0<=i<h.n, h.phases[0].states[i].is_some()
    ensures h.proposals[i].is_some(), quorum(h.proposal_seen[i],h.proposals,h.n),
        h.phases[0].states[i]==Some(if majority(h.proposal_seen[i],h.n) {1} else {0})
{
    reveal(initial_ok);
}

pub proof fn state_vote_evidence(p:Phase,n:int,i:int)
    requires phase_ok(p,n), 0 <= i < n, p.votes[i].is_some()
    ensures p.states[i].is_some(),
        quorum(p.state_seen[i],p.states,n),
        p.votes[i] == Some(vote_rule(p.state_seen[i],n))
{
    reveal(phase_ok);
    assert(p.votes.len() == n);
    assert(p.state_seen.len() == n);
    assert(0 <= i < p.votes.len());
    assert(quorum(p.state_seen[i],p.states,n));
}

proof fn vote_support(p:Phase,n:int,i:int,v:int)
    requires config(n), phase_ok(p,n), 0 <= i < n,
        0 <= v <= 1, p.votes[i] == Some(v)
    ensures count(p.states,v) >= q(n)
{
    state_vote_evidence(p,n,i);
    let r = p.state_seen[i];
    assert(v == vote_rule(r,n));
    assert(count(r,v) >= q(n));
    mono(r,p.states,v);
}

proof fn no_two_votes(p:Phase,n:int)
    requires config(n), phase_ok(p,n)
    ensures count(p.votes,0) == 0 || count(p.votes,1) == 0
{
    count_bounds(p.votes,0); count_bounds(p.votes,1);
    if count(p.votes,0) > 0 && count(p.votes,1) > 0 {
        count_witness(p.votes,0); count_witness(p.votes,1);
        let i = choose|i:int| 0 <= i < n && #[trigger] p.votes[i] == Some(0);
        let j = choose|j:int| 0 <= j < n && #[trigger] p.votes[j] == Some(1);
        vote_support(p,n,i,0); vote_support(p,n,j,1);
        distinct_counts(p.states,0,1); quorum_arithmetic(n);
        assert(false);
    }
}

proof fn decision_support(p:Phase,n:int,i:int,v:int)
    requires config(n),phase_ok(p,n),0 <= i < n,0 <= v <= 1,
        p.decisions[i] == Some(v)
    ensures count(p.votes,v) >= q(n)
{
    assert(p.decisions[i] == decide_rule(p.vote_seen[i],n));
    assert(quorum(p.vote_seen[i],p.votes,n));
    mono(p.vote_seen[i],p.votes,v);
}

proof fn same_phase_agreement(p:Phase,n:int,i:int,j:int)
    requires config(n),phase_ok(p,n),0 <= i < n,0 <= j < n,
        p.decisions[i].is_some(),p.decisions[j].is_some()
    ensures p.decisions[i] == p.decisions[j]
{
    let a=p.decisions[i].unwrap(); let b=p.decisions[j].unwrap();
    decision_support(p,n,i,a); decision_support(p,n,j,b);
    no_two_votes(p,n); quorum_arithmetic(n);
}

proof fn decision_locks_next(p:Phase,t:Phase,n:int,i:int,v:int)
    requires config(n),phase_ok(p,n),advance_ok(p,t,n),0 <= i < n,
        0 <= v <= 1,p.decisions[i] == Some(v)
    ensures locked(t.states,v)
{
    decision_support(p,n,i,v); no_two_votes(p,n); quorum_arithmetic(n);
    assert forall|j:int| 0 <= j < t.states.len() && #[trigger] t.states[j].is_some()
        implies t.states[j] == Some(v) by {
        let r=p.vote_seen[j];
        assert(quorum(r,p.votes,n));
        overlap_bound(p.votes,r,v);
        assert(count(r,v)>0);
        mono(r,p.votes,1-v); count_bounds(r,1-v);
        assert(count(r,1-v)==0);
        assert(t.states[j] == Some(advance_rule(r,p.coin)));
    }
}

proof fn locked_votes(p:Phase,n:int,v:int)
    requires config(n),phase_ok(p,n),0 <= v <= 1,locked(p.states,v)
    ensures locked(p.votes,v)
{
    assert forall|i:int| 0 <= i < p.votes.len() && #[trigger] p.votes[i].is_some()
        implies p.votes[i]==Some(v) by {
        let r=p.state_seen[i];
        assert(quorum(r,p.states,n));
        locked_sub(r,p.states,v); locked_count(r,v); quorum_arithmetic(n);
        distinct_counts(r,0,1);
        // r has length n but only q present; use zero witness if opposite vote.
        if count(r,1-v)>0 {
            count_witness(r,1-v);
            let j=choose|j:int|0 <= j < r.len() && #[trigger] r[j]==Some(1-v);
            locked_at(r,j,v);
            assert(false);
        }
        count_bounds(r,1-v);
        assert(p.votes[i]==Some(vote_rule(r,n)));
    }
}

proof fn locked_decisions(p:Phase,n:int,v:int)
    requires config(n),phase_ok(p,n),0 <= v <= 1,locked(p.states,v)
    ensures locked(p.decisions,v)
{
    locked_votes(p,n,v);
    assert forall|i:int| 0 <= i < p.decisions.len() && #[trigger] p.decisions[i].is_some()
        implies p.decisions[i]==Some(v) by {
        let r=p.vote_seen[i];
        assert(quorum(r,p.votes,n)); locked_sub(r,p.votes,v); locked_count(r,v); quorum_arithmetic(n);
        if count(r,1-v)>0 {
            count_witness(r,1-v);
            let j=choose|j:int|0 <= j < r.len() && #[trigger] r[j]==Some(1-v);
            locked_at(r,j,v);
            assert(false);
        }
        count_bounds(r,1-v);
        assert(p.decisions[i]==decide_rule(r,n));
    }
}

proof fn lock_preserved(p:Phase,t:Phase,n:int,v:int)
    requires config(n),phase_ok(p,n),advance_ok(p,t,n),0 <= v <= 1,locked(p.states,v)
    ensures locked(t.states,v)
{
    locked_votes(p,n,v);
    // In the exact n=2f+1, first-q model, a unanimous locked phase cannot
    // advance at all: every completing round-2 quorum decides. Prove it,
    // rather than assuming that all replicas finish simultaneously.
    assert forall|i:int| 0 <= i < t.states.len() && #[trigger] t.states[i].is_some()
        implies t.states[i]==Some(v) by {
        let r=p.vote_seen[i];
        assert(quorum(r,p.votes,n)); locked_sub(r,p.votes,v); locked_count(r,v); quorum_arithmetic(n);
        assert(decide_rule(r,n).is_some());
        assert(decide_rule(r,n).is_none());
        assert(false);
    }
}

proof fn propagate_lock(h:History,from:int,to:int,v:int)
    requires valid_history(h),0 <= from <= to < h.phases.len(),0 <= v <= 1,
        locked(h.phases[from].states,v)
    ensures locked(h.phases[to].states,v)
    decreases to-from
{
    if to>from {
        propagate_lock(h,from,to-1,v);
        assert(phase_ok(h.phases[to-1],h.n));
        let prev = to-1;
        assert(0 <= prev && prev+1 < h.phases.len());
        assert(advance_ok(h.phases[prev],h.phases[prev+1],h.n));
        assert(prev+1 == to);
        assert(advance_ok(h.phases[to-1],h.phases[to],h.n));
        lock_preserved(h.phases[to-1],h.phases[to],h.n,v);
    }
}

pub proof fn binary_agreement(h:History,p:int,r:int,i:int,j:int)
    requires valid_history(h),0 <= p < h.phases.len(),0 <= r < h.phases.len(),
        0 <= i < h.n,0 <= j < h.n,h.phases[p].decisions[i].is_some(),h.phases[r].decisions[j].is_some()
    ensures h.phases[p].decisions[i]==h.phases[r].decisions[j]
{
    if p==r {
        assert(phase_ok(h.phases[p],h.n)); same_phase_agreement(h.phases[p],h.n,i,j);
    } else if p<r {
        assert(phase_ok(h.phases[p],h.n));
        let v=h.phases[p].decisions[i].unwrap();
        assert(advance_ok(h.phases[p],h.phases[p+1],h.n));
        decision_locks_next(h.phases[p],h.phases[p+1],h.n,i,v);
        propagate_lock(h,p+1,r,v);
        assert(phase_ok(h.phases[r],h.n)); locked_decisions(h.phases[r],h.n,v);
    } else {
        assert(phase_ok(h.phases[r],h.n));
        let v=h.phases[r].decisions[j].unwrap();
        assert(advance_ok(h.phases[r],h.phases[r+1],h.n));
        decision_locks_next(h.phases[r],h.phases[r+1],h.n,j,v);
        propagate_lock(h,r+1,p,v);
        assert(phase_ok(h.phases[p],h.n)); locked_decisions(h.phases[p],h.n,v);
    }
}

// The corrected Ivy/Coq interface property is stronger locally: the same
// replica must have sent a predecessor State before it sends a later State.
pub proof fn started_pred(h:History,p:int,i:int)
    requires valid_history(h),0 < p < h.phases.len(),0 <= i < h.n,
        h.phases[p].states[i].is_some()
    ensures h.phases[p-1].states[i].is_some()
{
    let prev = p-1;
    assert(0 <= prev && prev+1 < h.phases.len());
    assert(advance_ok(h.phases[prev],h.phases[prev+1],h.n));
    assert(prev+1 == p);
    assert(advance_ok(h.phases[p-1],h.phases[p],h.n));
    assert(h.phases[p-1].votes[i].is_some());
    assert(phase_ok(h.phases[p-1],h.n));
}

// Coq's binary validity: every decided bit appeared in some initial State.
pub proof fn binary_validity(h:History,p:int,i:int,v:int)
    requires valid_history(h),0 <= p < h.phases.len(),0 <= i < h.n,
        0 <= v <= 1,h.phases[p].decisions[i]==Some(v)
    ensures exists|j:int|0 <= j < h.n && #[trigger] h.phases[0].states[j]==Some(v)
{
    if !(exists|j:int|0 <= j < h.n && #[trigger] h.phases[0].states[j]==Some(v)) {
        assert(phase_ok(h.phases[0],h.n));
        assert forall|j:int|0 <= j < h.phases[0].states.len() && #[trigger] h.phases[0].states[j].is_some()
            implies h.phases[0].states[j]==Some(1-v) by {
            assert(h.phases[0].states[j]!=Some(v));
            assert(0 <= h.phases[0].states[j].unwrap() <= 1);
        }
        propagate_lock(h,0,p,1-v);
        assert(phase_ok(h.phases[p],h.n)); locked_decisions(h.phases[p],h.n,1-v);
        assert(h.phases[p].decisions.len() == h.n);
        locked_at(h.phases[p].decisions,i,1-v);
        assert(false);
    }
}

pub proof fn accept_has_majority(h:History,p:int,i:int)
    requires valid_history(h),0 <= p < h.phases.len(),0 <= i < h.n,
        h.phases[p].decisions[i]==Some(1)
    ensures majority(h.proposals,h.n)
{
    if !majority(h.proposals,h.n) {
        assert forall|j:int|0 <= j < h.phases[0].states.len() && #[trigger] h.phases[0].states[j].is_some()
            implies h.phases[0].states[j]==Some(0) by {
            assert(quorum(h.proposal_seen[j],h.proposals,h.n));
            if majority(h.proposal_seen[j],h.n) {
                let v=choose|v:int|#[trigger] count(h.proposal_seen[j],v)>=q(h.n);
                mono(h.proposal_seen[j],h.proposals,v); assert(majority(h.proposals,h.n)); assert(false);
            }
        }
        propagate_lock(h,0,p,0);
        assert(phase_ok(h.phases[p],h.n)); locked_decisions(h.phases[p],h.n,0);
        assert(h.phases[p].decisions.len() == h.n);
        locked_at(h.phases[p].decisions,i,0);
        assert(false);
    }
}

pub proof fn return_agreement(h:History,a:int,b:int)
    requires valid_history(h),0 <= a < h.returns.len(),0 <= b < h.returns.len()
    ensures h.returns[a].value==h.returns[b].value
{
    let x=h.returns[a]; let y=h.returns[b];
    assert(return_ok(h,x)); assert(return_ok(h,y));
    binary_agreement(h,x.phase,y.phase,x.replica,y.replica);
    if x.value.is_some() && y.value.is_some() {
        let u=x.value.unwrap(); let v=y.value.unwrap();
        mono(x.proposal_evidence,h.proposals,u); mono(y.proposal_evidence,h.proposals,v);
        if u!=v { distinct_counts(h.proposals,u,v); quorum_arithmetic(h.n); assert(false); }
    }
}

pub proof fn return_validity(h:History,a:int)
    requires valid_history(h),0 <= a < h.returns.len(),h.returns[a].value.is_some()
    ensures exists|i:int|0 <= i < h.n && #[trigger] h.proposals[i]==h.returns[a].value
{
    let x=h.returns[a]; assert(return_ok(h,x));
    mono(x.proposal_evidence,h.proposals,x.value.unwrap()); quorum_arithmetic(h.n);
    count_witness(h.proposals,x.value.unwrap());
}

// Explicit top-level safety over all admitted partial histories, not bounded phases.
pub proof fn theorem_history_safety(h:History)
    requires valid_history(h)
    ensures
        forall|a:int,b:int|0 <= a < h.returns.len() && 0 <= b < h.returns.len()
            ==> #[trigger] h.returns[a].value == #[trigger] h.returns[b].value,
        forall|a:int|0 <= a < h.returns.len() && #[trigger] h.returns[a].value.is_some()
            ==> exists|i:int|0 <= i < h.n && #[trigger] h.proposals[i]==h.returns[a].value
{
    assert forall|a:int,b:int|0 <= a < h.returns.len() && 0 <= b < h.returns.len()
        implies #[trigger] h.returns[a].value==#[trigger] h.returns[b].value by { return_agreement(h,a,b); }
    assert forall|a:int|0 <= a < h.returns.len() && #[trigger] h.returns[a].value.is_some()
        implies exists|i:int|0 <= i < h.n && #[trigger] h.proposals[i]==h.returns[a].value
        by { return_validity(h,a); }
}

} // verus!
fn main() {}
