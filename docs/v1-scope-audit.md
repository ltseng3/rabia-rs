# V1 scope and proof architecture audit

## Evidence and scope

- Original Rabia source revision: bcc5545fde5e57bb39e0657cdfe92e6159beccd5, proofs/coq/weak_mvc.v and proofs/ivy/weak_mvc.ivy.
- Independent reference: verse-lab/veil revision 4820f53, Benchmarks/Veil/RabiaMore.lean.
- History proof baseline: 346c9dca42fd18c7d189468060ac88181765c1e7, [CI run 49151159241](https://github.com/ltseng3/rabia-rs/actions/runs/49151159241). Verus 0.2026.10.18.7d82994, Rust 1.99.1, --no-cheating, 30 verified / 0 errors.
- The original theorem contracts remain unchanged. The two repairs are quantifier-access helpers, with no change to logical guards.
- The history model covers a single slot, static odd n=2f+1, genuine same-slot/same-phase messages, distinct senders, frozen first n-f receipts, arbitrary consistent coin per phase, no Byzantine behavior or restart. It admits crashes/stalls by allowing absent messages; no liveness claim.

## Coq-to-Verus dependency map

1. Coq state_value_locked / good_succ_good / started_good: decision_locks_next, lock_preserved, propagate_lock. The latter inducts over phase distance.
2. Coq started_pred: started_pred establishes predecessor send by the same replica.
3. Coq decision_bc_same_round_agree / vl_decision_bc_agree: vote_support, decision_support, no_two_votes, same_phase_agreement, locked_decisions.
4. Coq agreement_bc and validity_bc: binary_agreement, binary_validity. Validity uses the contrapositive of initial locking rather than a backward state-witness induction.
5. Coq agreement1, agreement2, validity: return_agreement and return_validity. The common supported non-null proposal is unique by cardinality; empty versus nonempty excluded by binary agreement.
6. Coq invariant definition uses reflexive-transitive closure of steps. Verus theorem_history_safety previously required valid_history. This is the missing *execution induction*, separate from phase induction.

## Operational bridge (proof/v1-operational)

spec/operational.rs defines init, batch_next, allocate_next, next, trace_ok independently of valid_history.
The batch relation admits grouping independent local actions whose guards depend on the OLD sent history. It is a safety abstraction, not a claim that runtime events are synchronized. Every old sent cell is preserved; new votes/decisions/advances must be justified by old authentic quorum evidence; old frozen certificates are preserved; a new return requires a prior recorded binary decision and authentic evidence. A separate allocation step adds an empty phase and fixes its coin. No safety property is inserted into next. Future refinement must show that every real event maps to a permitted step (or finite sequence of steps). Crashes are represented by stuttering; a crash-stop implementation must restrict future actions explicitly.

Proof structure:
- sub_at, sub_chain, keep_quorum: old evidence survives append-only sent histories.
- empty_phase_ok, init_valid, init_exists: initialization.
- phase_preserved, start_preserved, advance_preserved, keep_return: one invariant component at a time.
- batch_preserves, allocate_preserves, next_preserves: inductiveness.
- trace_valid, theorem_trace_safety: finite trace induction, then reuse verified history theorem.

The operational model deliberately allows arbitrary changes to unused receipt rows, does not represent network send queues, and abstracts receipt collection to an atomic freeze of a genuine quorum. No executable implementation/refinement is claimed. Need constructive nonempty accepting and forfeiting traces and Verus negative controls before accepting V1; bounded Z3 witnesses are useful but not a replacement for those checks.

## Recovery/liveness finding (protocol-owner review)

Source: [Rabia Errata](https://cs.nyu.edu/~apanda/classes/sp26/papers/rabia-errata.pdf), Wen Zhang, Aurojit Panda and Joseph Tassarotti, note prepared for NYU's 2024 graduate distributed systems class. It describes a gap in original Algorithm 3: historical existence of proposal majority does not imply any live replica retained that majority.

Concrete scenario (n=3, f=1):
- Proposals R0=X, R1=X, R2=Y. R0 freezes {R0,R1}, sees majority X, sends binary state 1. R1 and R2 freeze {R1,R2}, send 0.
- R0 crashes after sending state 1, before sending a vote. Each live replica receives its own 0 and R0's 1, votes unknown, collects the two live unknown votes and uses common coin 1.
- Both live replicas send 1 in the next phase, vote 1, decide 1. Neither frozen proposal collector contains a majority. A recovery request relying on another live replica's frozen majority can wait indefinitely even if remaining messages arrive. This is relevant to original Go collector behavior; it is not a contradiction of agreement or proposal validity.
- A local Z3 check of this exact binary history returned SAT on 4.13.3.0. The frozen proposal quorum witnesses are explicitly constrained. This is a finite witness of the recovery gap, not a full liveness model or proof of the corrected protocol.

The errata proposes carrying the selected proposal itself (or empty) through consensus, with self-vote included in every round-2 quorum. If only unknown votes are received, the replica's own unknown vote implies it observed both possible states; it can recover the candidate from the State quorum rather than depending on Algorithm 3. We have NOT changed the baseline protocol. Its initial proposal threshold is printed as strictly greater than floor(n/2)+1, which is inconsistent with the intended exact quorum of n-f=f+1; the intended >= threshold needs explicit owner confirmation.

Recommendation: retain the original binary-state proof as a reference and prove a distinct value-carrying refinement/variant before implementing production Rabia. Separate safety (including value provenance) from payload availability and probabilistic liveness. Decide whether to carry actual payload or immutable ID plus a separately verified data-availability contract; a bare ID does not establish that the payload is recoverable.

## Acceptance gates

- V0 original Coq rerun passed; original/corrected Ivy and independent Veil reruns open.
- V1 history proof verified; operational proof is a separate candidate until its CI passes.
- Require explicit proof that actual modeled actions map to raw next, nonvacuity, mutation checks and protocol-owner review. No liveness or SMR linearizability claim.
- No separate autonomous agent was invoked: no agent delegation tool was exposed in this chat. This is a single-agent cross-check against independent formalizations and real CI.
