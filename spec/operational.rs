//! Operational bridge for the original binary-state Weak-MVC safety model.
//! The green history proof is imported without changing its contracts.
//! This is a new verification candidate, not an executable protocol.
#[path = "weak_mvc.rs"]
pub mod weak_mvc;
use weak_mvc::*;
use weak_mvc::sub;
use vstd::prelude::*;

verus! {

pub open spec fn empty_row(n:int) -> Row {
    Seq::new(n as nat, |i:int| None)
}
pub open spec fn empty_seen(n:int) -> Seq<Row> {
    Seq::new(n as nat, |i:int| empty_row(n))
}
pub open spec fn empty_phase(n:int,c:bool) -> Phase {
    Phase {
        states:empty_row(n), votes:empty_row(n), decisions:empty_row(n),
        state_seen:empty_seen(n), vote_seen:empty_seen(n), coin:c,
    }
}
pub open spec fn init(h:History) -> bool {
    config(h.n) && h.proposals==empty_row(h.n)
    && h.proposal_seen==empty_seen(h.n)
    && h.phases.len()==1
    && h.phases[0]==empty_phase(h.n,h.phases[0].coin)
    && h.returns.len()==0
}

// These are structural constraints, not the history safety invariant.
// All updates are local actions using evidence from the OLD state. Independent
// actions may be grouped, but no newly written message can justify another
// newly written message in the same step. A single event is a special case.
pub open spec fn shape(p:Phase,n:int) -> bool {
    p.states.len()==n && p.votes.len()==n && p.decisions.len()==n
    && p.state_seen.len()==n && p.vote_seen.len()==n
}
pub open spec fn typed(p:Phase) -> bool {
    alphabet(p.states,1) && alphabet(p.votes,2) && alphabet(p.decisions,1)
}
pub open spec fn phase_delta(a:Phase,b:Phase,n:int) -> bool {
    shape(a,n) && shape(b,n) && typed(b)
    && a.coin==b.coin
    && sub(a.states,b.states) && sub(a.votes,b.votes) && sub(a.decisions,b.decisions)
    && (forall|i:int| 0<=i<n && (#[trigger] b.votes[i]).is_some()
        ==> if a.votes[i].is_some() {
            b.state_seen[i]==a.state_seen[i]
        } else {
            a.states[i].is_some()
            && quorum(b.state_seen[i],a.states,n)
            && b.votes[i]==Some(vote_rule(b.state_seen[i],n))
        })
    && (forall|i:int| 0<=i<n && (#[trigger] b.decisions[i]).is_some()
        ==> if a.decisions[i].is_some() {
            b.vote_seen[i]==a.vote_seen[i]
        } else {
            a.votes[i].is_some()
            && quorum(b.vote_seen[i],a.votes,n)
            && b.decisions[i]==decide_rule(b.vote_seen[i],n)
        })
}
pub open spec fn start_delta(a:History,b:History) -> bool {
    a.phases.len()>0 && b.phases.len()>0
    && a.proposals.len()==a.n && b.proposals.len()==a.n
    && a.proposal_seen.len()==a.n && b.proposal_seen.len()==a.n
    && a.phases[0].states.len()==a.n && b.phases[0].states.len()==a.n
    && (forall|i:int| 0<=i<a.n && (#[trigger] b.phases[0].states[i]).is_some()
        ==> if a.phases[0].states[i].is_some() {
            b.proposal_seen[i]==a.proposal_seen[i]
        } else {
            a.proposals[i].is_some()
            && quorum(b.proposal_seen[i],a.proposals,a.n)
            && b.phases[0].states[i]==Some(if majority(b.proposal_seen[i],a.n) {1} else {0})
        })
}
pub open spec fn advance_delta(a:Phase,b:Phase,c:Phase,d:Phase,n:int) -> bool {
    // a,b are old/new predecessor; c,d old/new successor.
    shape(a,n) && shape(b,n) && shape(c,n) && shape(d,n)
    && (forall|i:int| 0<=i<n && (#[trigger] d.states[i]).is_some()
        ==> b.decisions[i].is_none()
            && if c.states[i].is_some() {
                b.vote_seen[i]==a.vote_seen[i]
            } else {
                a.votes[i].is_some() && a.decisions[i].is_none()
                && quorum(b.vote_seen[i],a.votes,n)
                && decide_rule(b.vote_seen[i],n).is_none()
                && d.states[i]==Some(advance_rule(b.vote_seen[i],a.coin))
            })
}
pub open spec fn return_delta(a:History,b:History) -> bool {
    a.returns.len()<=b.returns.len()<=a.returns.len()+1
    && (forall|i:int| 0<=i<a.returns.len() ==> #[trigger] b.returns[i]==a.returns[i])
    && (b.returns.len()>a.returns.len() ==> {
        let r=b.returns[a.returns.len() as int];
        // Local return guard: a recorded binary decision and, for accept,
        // genuine proposal-majority evidence. No agreement assumption.
        return_ok(a,r)
        && (forall|i:int| 0<=i<a.returns.len() ==> (#[trigger] a.returns[i]).replica!=r.replica)
    })
}
pub open spec fn batch_next(a:History,b:History) -> bool {
    a.n==b.n && config(a.n)
    && a.phases.len()==b.phases.len() && a.phases.len()>0
    && sub(a.proposals,b.proposals)
    && start_delta(a,b)
    && (forall|p:int| 0<=p<a.phases.len()
        ==> #[trigger] phase_delta(a.phases[p],b.phases[p],a.n))
    && (forall|p:int| 0<=p && p+1<a.phases.len()
        ==> #[trigger] advance_delta(a.phases[p],b.phases[p],a.phases[p+1],b.phases[p+1],a.n))
    && return_delta(a,b)
}
pub open spec fn allocate_next(a:History,b:History) -> bool {
    a.n==b.n && config(a.n) && a.phases.len()>0
    && a.proposals==b.proposals && a.proposal_seen==b.proposal_seen
    && a.returns==b.returns && b.phases.len()==a.phases.len()+1
    && b.phases==a.phases.push(empty_phase(a.n,b.phases.last().coin))
}
pub open spec fn next(a:History,b:History) -> bool {
    batch_next(a,b) || allocate_next(a,b)
}

// --- Shared proof interface: monotone sent histories preserve old evidence. ---
proof fn sub_at(a:Row,b:Row,i:int)
    requires sub(a,b),0<=i<a.len(),a[i].is_some()
    ensures a[i]==b[i]
{
    reveal(sub);
}
proof fn sub_chain(a:Row,b:Row,c:Row)
    requires sub(a,b),sub(b,c)
    ensures sub(a,c)
{
    assert forall|i:int|0<=i<a.len() && #[trigger] a[i].is_some()
        implies a[i]==c[i] by {
        sub_at(a,b,i);
        sub_at(b,c,i);
    }
}
proof fn keep_quorum(r:Row,a:Row,b:Row,n:int)
    requires quorum(r,a,n),sub(a,b)
    ensures quorum(r,b,n)
{
    sub_chain(r,a,b);
}

// --- Initialization ---
proof fn empty_phase_ok(n:int,c:bool)
    requires config(n)
    ensures phase_ok(empty_phase(n,c),n)
{
    let p=empty_phase(n,c);
    assert forall|i:int|0<=i<n implies #[trigger] p.states[i]==None by {};
    assert forall|i:int|0<=i<n implies #[trigger] p.votes[i]==None by {};
    assert forall|i:int|0<=i<n implies #[trigger] p.decisions[i]==None by {};
    assert(alphabet(p.states,1));
    assert(alphabet(p.votes,2));
    assert(alphabet(p.decisions,1));
    assert(phase_ok(p,n));
}
pub proof fn init_valid(h:History)
    requires init(h)
    ensures valid_history(h)
{
    empty_phase_ok(h.n,h.phases[0].coin);
    assert(initial_ok(h));
    assert forall|p:int|0<=p<h.phases.len() implies #[trigger] phase_ok(h.phases[p],h.n) by {
        assert(p==0);
    }
}
pub proof fn init_exists(n:int)
    requires config(n)
    ensures exists|h:History| init(h) && h.n==n
{
    let h=History {
        n,proposals:empty_row(n),proposal_seen:empty_seen(n),
        phases:seq![empty_phase(n,false)],returns:Seq::empty()
    };
    assert(init(h));
}

// --- Component preservation, not an invariant assumed in next. ---
proof fn phase_preserved(a:Phase,b:Phase,n:int)
    requires phase_ok(a,n),phase_delta(a,b,n)
    ensures phase_ok(b,n)
{
    assert forall|i:int|0<=i<n && (#[trigger] b.votes[i]).is_some()
        implies b.states[i].is_some() && quorum(b.state_seen[i],b.states,n)
          && b.votes[i]==Some(vote_rule(b.state_seen[i],n)) by {
        if a.votes[i].is_some() {
            sub_at(a.votes,b.votes,i);
            assert(a.states[i].is_some());
            assert(quorum(a.state_seen[i],a.states,n));
            assert(a.votes[i]==Some(vote_rule(a.state_seen[i],n)));
            assert(b.state_seen[i]==a.state_seen[i]);
        } else {
            assert(a.states[i].is_some());
            assert(quorum(b.state_seen[i],a.states,n));
        }
        sub_at(a.states,b.states,i);
        keep_quorum(b.state_seen[i],a.states,b.states,n);
    }
    assert forall|i:int|0<=i<n && #[trigger] b.decisions[i].is_some()
        implies b.votes[i].is_some() && quorum(b.vote_seen[i],b.votes,n)
          && b.decisions[i]==decide_rule(b.vote_seen[i],n) by {
        if a.decisions[i].is_some() {
            sub_at(a.decisions,b.decisions,i);
            assert(a.votes[i].is_some());
            assert(quorum(a.vote_seen[i],a.votes,n));
            assert(a.decisions[i]==decide_rule(a.vote_seen[i],n));
            assert(b.vote_seen[i]==a.vote_seen[i]);
        } else {
            assert(a.votes[i].is_some());
            assert(quorum(b.vote_seen[i],a.votes,n));
        }
        sub_at(a.votes,b.votes,i);
        keep_quorum(b.vote_seen[i],a.votes,b.votes,n);
    }
    assert(phase_ok(b,n));
}
proof fn start_preserved(a:History,b:History)
    requires initial_ok(a),a.n==b.n,start_delta(a,b),sub(a.proposals,b.proposals),
        sub(a.phases[0].states,b.phases[0].states)
    ensures initial_ok(b)
{
    let n=a.n;
    assert forall|i:int|0<=i<n && #[trigger] b.phases[0].states[i].is_some()
        implies b.proposals[i].is_some() && quorum(b.proposal_seen[i],b.proposals,n)
          && b.phases[0].states[i]==Some(if majority(b.proposal_seen[i],n) {1} else {0}) by {
        if a.phases[0].states[i].is_some() {
            sub_at(a.phases[0].states,b.phases[0].states,i);
            assert(a.proposals[i].is_some());
            assert(quorum(a.proposal_seen[i],a.proposals,n));
            assert(a.phases[0].states[i]==Some(if majority(a.proposal_seen[i],n) {1} else {0}));
            assert(b.proposal_seen[i]==a.proposal_seen[i]);
        } else {
            assert(a.proposals[i].is_some());
            assert(quorum(b.proposal_seen[i],a.proposals,n));
        }
        sub_at(a.proposals,b.proposals,i);
        keep_quorum(b.proposal_seen[i],a.proposals,b.proposals,n);
    }
    assert(initial_ok(b));
}
proof fn advance_preserved(a:Phase,b:Phase,c:Phase,d:Phase,n:int)
    requires advance_ok(a,c,n),phase_delta(a,b,n),phase_delta(c,d,n),
        advance_delta(a,b,c,d,n)
    ensures advance_ok(b,d,n)
{
    assert forall|i:int|0<=i<n && #[trigger] d.states[i].is_some()
        implies b.votes[i].is_some() && b.decisions[i].is_none()
          && quorum(b.vote_seen[i],b.votes,n)
          && decide_rule(b.vote_seen[i],n).is_none()
          && d.states[i]==Some(advance_rule(b.vote_seen[i],b.coin)) by {
        assert(b.decisions[i].is_none());
        if c.states[i].is_some() {
            sub_at(c.states,d.states,i);
            assert(a.votes[i].is_some());
            assert(quorum(a.vote_seen[i],a.votes,n));
            assert(decide_rule(a.vote_seen[i],n).is_none());
            assert(c.states[i]==Some(advance_rule(a.vote_seen[i],a.coin)));
            assert(b.vote_seen[i]==a.vote_seen[i]);
        } else {
            assert(a.votes[i].is_some());
            assert(quorum(b.vote_seen[i],a.votes,n));
        }
        sub_at(a.votes,b.votes,i);
        keep_quorum(b.vote_seen[i],a.votes,b.votes,n);
    }
    assert(advance_ok(b,d,n));
}
proof fn keep_return(a:History,b:History,r:ReturnRecord)
    requires batch_next(a,b), return_ok(a,r),
        phase_ok(a.phases[r.phase],a.n)
    ensures return_ok(b,r)
{
    let p=r.phase;
    assert(phase_delta(a.phases[p],b.phases[p],a.n));
    assert(a.phases[p].decisions[r.replica].is_some());
    sub_at(a.phases[p].decisions,b.phases[p].decisions,r.replica);
    if r.value.is_some() {
        sub_chain(r.proposal_evidence,a.proposals,b.proposals);
    }
}

proof fn batch_preserves(a:History,b:History)
    requires valid_history(a),batch_next(a,b)
    ensures valid_history(b)
{
    let n=a.n;
    assert(phase_delta(a.phases[0],b.phases[0],n));
    start_preserved(a,b);
    assert forall|p:int|0<=p<b.phases.len() implies #[trigger] phase_ok(b.phases[p],n) by {
        assert(phase_ok(a.phases[p],n));
        assert(phase_delta(a.phases[p],b.phases[p],n));
        phase_preserved(a.phases[p],b.phases[p],n);
    }
    assert forall|p:int|0<=p && p+1<b.phases.len()
        implies #[trigger] advance_ok(b.phases[p],b.phases[p+1],n) by {
        assert(advance_ok(a.phases[p],a.phases[p+1],n));
        assert(phase_delta(a.phases[p],b.phases[p],n));
        let j=p+1;
        assert(phase_delta(a.phases[j],b.phases[j],n));
        assert(advance_delta(a.phases[p],b.phases[p],a.phases[p+1],b.phases[p+1],n));
        advance_preserved(a.phases[p],b.phases[p],a.phases[p+1],b.phases[p+1],n);
    }
    assert forall|i:int|0<=i<b.returns.len() implies #[trigger] return_ok(b,b.returns[i]) by {
        let r=b.returns[i];
        if i<a.returns.len() {
            assert(r==a.returns[i]);
            assert(return_ok(a,a.returns[i]));
        } else {
            assert(i==a.returns.len());
            assert(return_ok(a,r));
        }
        assert(phase_ok(a.phases[r.phase],n));
        keep_return(a,b,r);
    }
}
proof fn allocate_preserves(a:History,b:History)
    requires valid_history(a),allocate_next(a,b)
    ensures valid_history(b)
{
    let n=a.n;
    let last=a.phases.len() as int;
    assert(b.phases[0]==a.phases[0]);
    assert(initial_ok(b));
    assert(b.phases[last]==empty_phase(n,b.phases.last().coin));
    empty_phase_ok(n,b.phases.last().coin);
    assert forall|p:int|0<=p<b.phases.len() implies #[trigger] phase_ok(b.phases[p],n) by {
        if p<last {
            assert(b.phases[p]==a.phases[p]);
            assert(phase_ok(a.phases[p],n));
        } else { assert(p==last); }
    }
    assert forall|p:int|0<=p && p+1<b.phases.len()
        implies #[trigger] advance_ok(b.phases[p],b.phases[p+1],n) by {
        assert(b.phases[p]==a.phases[p]);
        if p+1<last {
            assert(b.phases[p+1]==a.phases[p+1]);
            assert(advance_ok(a.phases[p],a.phases[p+1],n));
        } else {
            assert(p+1==last);
            assert(phase_ok(a.phases[p],n));
            assert forall|i:int|0<=i<n implies #[trigger] b.phases[p+1].states[i]==None by {};
        }
    }
    assert forall|i:int|0<=i<b.returns.len() implies #[trigger] return_ok(b,b.returns[i]) by {
        let r=b.returns[i];
        assert(return_ok(a,a.returns[i]));
        assert(b.phases[r.phase]==a.phases[r.phase]);
    }
}
pub proof fn next_preserves(a:History,b:History)
    requires valid_history(a),next(a,b)
    ensures valid_history(b)
{
    if batch_next(a,b) { batch_preserves(a,b); }
    else { allocate_preserves(a,b); }
}

// Coq rtc-style induction over finite traces. No bound on n or trace length.
pub open spec fn trace_ok(t:Seq<History>) -> bool {
    t.len()>0 && init(t[0])
    && forall|i:int|0<=i && i+1<t.len() ==> #[trigger] next(t[i],t[i+1])
}
pub proof fn trace_valid(t:Seq<History>,k:int)
    requires trace_ok(t),0<=k<t.len()
    ensures valid_history(t[k])
    decreases k
{
    if k==0 { init_valid(t[0]); }
    else {
        let j=k-1;
        trace_valid(t,j);
        assert(next(t[j],t[j+1]));
        next_preserves(t[j],t[k]);
    }
}
pub proof fn theorem_trace_safety(t:Seq<History>,k:int)
    requires trace_ok(t),0<=k<t.len()
    ensures
        forall|a:int,b:int|0<=a<t[k].returns.len() && 0<=b<t[k].returns.len()
          ==> #[trigger] t[k].returns[a].value==#[trigger] t[k].returns[b].value,
        forall|a:int|0<=a<t[k].returns.len() && #[trigger] t[k].returns[a].value.is_some()
          ==> exists|i:int|0<=i<t[k].n && #[trigger] t[k].proposals[i]==t[k].returns[a].value
{
    trace_valid(t,k);
    theorem_history_safety(t[k]);
}


// ---------- Constructive nonvacuity: 3 replicas, one inactive ----------
// Both live replicas count their own message. The same raw transition
// relation must admit a nonempty accept and an empty (forfeit) execution.
pub open spec fn witness_proposals(accept:bool) -> Row {
    seq![Some(42int), Some(if accept {42int} else {43int}), None]
}
pub open spec fn witness_bits(accept:bool) -> Row {
    let v=if accept {1int} else {0int};
    seq![Some(v), Some(v), None]
}
pub open spec fn witness_seen(r:Row) -> Seq<Row> {
    seq![r,r,empty_row(3)]
}
pub open spec fn witness_return(accept:bool,i:int) -> ReturnRecord {
    ReturnRecord { replica:i,phase:0,
        value:if accept {Some(42int)} else {None},
        proposal_evidence:if accept {witness_proposals(accept)} else {empty_row(3)}
    }
}
pub open spec fn witness_history(accept:bool,stage:int) -> History {
    let p=witness_proposals(accept);
    let r=witness_bits(accept);
    let e=empty_row(3);
    let es=empty_seen(3);
    let phase=Phase {
        states:if stage>=2 {r} else {e},
        votes:if stage>=3 {r} else {e},
        decisions:if stage>=4 {r} else {e},
        state_seen:if stage>=3 {witness_seen(r)} else {es},
        vote_seen:if stage>=4 {witness_seen(r)} else {es},
        coin:false,
    };
    History {
        n:3, proposals:if stage>=1 {p} else {e},
        proposal_seen:if stage>=2 {witness_seen(p)} else {es},
        phases:seq![phase],
        returns:if stage<5 {Seq::empty()} else if stage==5 {
            seq![witness_return(accept,0)]
        } else {seq![witness_return(accept,0),witness_return(accept,1)]},
    }
}
pub open spec fn witness_trace(accept:bool) -> Seq<History> {
    Seq::new(7, |k:int| witness_history(accept,k))
}
proof fn empty_sub(r:Row)
    ensures sub(empty_row(r.len() as int),r)
{
    assert forall|i:int|0<=i<r.len() implies #[trigger] empty_row(r.len() as int)[i]==None by {};
}
proof fn self_sub(r:Row)
    ensures sub(r,r)
{}
proof fn witness_row_facts(accept:bool)
    ensures
        witness_proposals(accept).len()==3,
        witness_bits(accept).len()==3,
        present(witness_proposals(accept))==2,
        present(witness_bits(accept))==2,
        quorum(witness_proposals(accept),witness_proposals(accept),3),
        quorum(witness_bits(accept),witness_bits(accept),3),
        majority(witness_proposals(accept),3)==accept,
        vote_rule(witness_bits(accept),3)==if accept {1int} else {0int},
        decide_rule(witness_bits(accept),3)==Some(if accept {1int} else {0int}),
        typed(Phase { states:witness_bits(accept),votes:witness_bits(accept),
            decisions:witness_bits(accept),state_seen:empty_seen(3),
            vote_seen:empty_seen(3),coin:false }),
{
    let p=witness_proposals(accept);
    let r=witness_bits(accept);
    assert(p.len()==3 && r.len()==3);
    self_sub(p); self_sub(r);
    assert(present(p)==2 && present(r)==2) by { reveal_with_fuel(present,5); }
    if accept {
        assert(count(p,42)==2) by { reveal_with_fuel(count,5); }
        assert(majority(p,3));
        assert(count(r,0)==0 && count(r,1)==2) by { reveal_with_fuel(count,5); }
    } else {
        assert forall|v:int| #[trigger] count(p,v)<2 by {
            reveal_with_fuel(count,5);
        }
        assert(!majority(p,3));
        assert(count(r,0)==2 && count(r,1)==0) by { reveal_with_fuel(count,5); }
    }
    assert forall|i:int|0<=i<3 && #[trigger] r[i].is_some()
        implies 0<=r[i].unwrap()<=1 by {
        assert(i==0 || i==1 || i==2);
    }
    assert(alphabet(r,1) && alphabet(r,2));
}
proof fn witness_step(accept:bool,k:int)
    requires 0<=k<6
    ensures next(witness_history(accept,k),witness_history(accept,k+1))
{
    let a=witness_history(accept,k);
    let b=witness_history(accept,k+1);
    let p=witness_proposals(accept);
    let r=witness_bits(accept);
    let e=empty_row(3);
    witness_row_facts(accept);
    empty_sub(p); empty_sub(r); self_sub(p); self_sub(r); self_sub(e);
    assert(e.len()==3);
    let old=a.phases[0];
    let post=b.phases[0];
    assert(shape(old,3) && shape(post,3));
    assert(typed(post));
    assert(sub(a.proposals,b.proposals));
    assert(sub(old.states,post.states) && sub(old.votes,post.votes) && sub(old.decisions,post.decisions));
    assert forall|i:int|0<=i<3 && (#[trigger] post.votes[i]).is_some()
        implies if old.votes[i].is_some() {
            post.state_seen[i]==old.state_seen[i]
        } else {
            old.states[i].is_some() && quorum(post.state_seen[i],old.states,3)
            && post.votes[i]==Some(vote_rule(post.state_seen[i],3))
        } by {
        assert(i==0 || i==1 || i==2);
        assert(i!=2);
    }
    assert forall|i:int|0<=i<3 && (#[trigger] post.decisions[i]).is_some()
        implies if old.decisions[i].is_some() {
            post.vote_seen[i]==old.vote_seen[i]
        } else {
            old.votes[i].is_some() && quorum(post.vote_seen[i],old.votes,3)
            && post.decisions[i]==decide_rule(post.vote_seen[i],3)
        } by {
        assert(i==0 || i==1 || i==2);
        assert(i!=2);
    }
    assert(phase_delta(old,post,3));
    assert forall|i:int|0<=i<3 && (#[trigger] post.states[i]).is_some()
        implies if old.states[i].is_some() {
            b.proposal_seen[i]==a.proposal_seen[i]
        } else {
            a.proposals[i].is_some() && quorum(b.proposal_seen[i],a.proposals,3)
            && post.states[i]==Some(if majority(b.proposal_seen[i],3) {1} else {0})
        } by {
        assert(i==0 || i==1 || i==2);
        assert(i!=2);
    }
    assert(start_delta(a,b));
    if k==4 || k==5 {
        let i=k-4;
        let rec=witness_return(accept,i);
        assert(b.returns[a.returns.len() as int]==rec);
        assert(old.decisions[i]==Some(if accept {1int} else {0int}));
        assert(return_ok(a,rec)) by {
            if accept {
                reveal_with_fuel(count,5);
                assert(count(p,42)==2);
            }
        }
        assert forall|j:int|0<=j<a.returns.len() implies (#[trigger] a.returns[j]).replica!=rec.replica by {
            assert(k==5 && j==0);
        }
    }
    assert(return_delta(a,b));
    assert forall|j:int|0<=j<a.phases.len() implies #[trigger] phase_delta(a.phases[j],b.phases[j],a.n) by {
        assert(j==0);
    }
    assert(batch_next(a,b));
}
pub proof fn theorem_nonvacuity(accept:bool)
    ensures trace_ok(witness_trace(accept)),
        witness_trace(accept)[6].returns.len()==2,
        witness_trace(accept)[6].returns[0].value==if accept {Some(42int)} else {None},
        witness_trace(accept)[6].returns[1].value==if accept {Some(42int)} else {None},
{
    let t=witness_trace(accept);
    assert(init(t[0]));
    assert forall|k:int|0<=k && k+1<t.len() implies #[trigger] next(t[k],t[k+1]) by {
        witness_step(accept,k);
    }
    assert(trace_ok(t));
}

} // verus!
fn main() {}
