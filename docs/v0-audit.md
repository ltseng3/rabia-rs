# V0: reference audit (not a reproduced proof)

The two original files were retrieved and inspected at the full Rabia commit in `reference/sources.lock`. The blob hashes are identical to those at the earlier commit cited by the CAV 2025 Veil artifact. The two Veil files were retrieved at 4820f53. Reference sources are not vendored; obtain exact files from these pins. No Ivy, Coq, Lean or Verus execution is claimed.

## Source audit

Coq declares state, node, proposal, quorum sorts and transition/initial predicates abstractly. It imports 12 invariant statements as axioms. They are meant to be justified by Ivy. The invariant interface, not the entire Coq kernel, is the main V0 audit boundary.

| Coq invariant axiom | Ivy counterpart | Finding |
|---|---|---|
| vote_rnd1_pred_rnd1_invariant | vote_rnd1_pred_rnd | Same intended phase-predecessor value property; different naming |
| vl_decision_bc_agree_invariant | vl_decision_bc_agree | Matches intended lock/decision agreement |
| decision_bc_same_round_agree_invariant | decision_bc_same_round_agree | Matches intended same-phase agreement |
| good_succ_good_invariant | good_succ_good | Requires phase-successor interpretation |
| decision_full_val_agree_invariant | decision_full_val_agree | Matches intended non-null agreement |
| decision_full_val_inv_invariant | decision_full_val_inv | Matches accept-to-binary bridge |
| decision_full_val_validity_invariant | decision_full_val_validity | Matches weak validity |
| decision_full_noval_inv_invariant | decision_full_noval_inv | Matches null-to-binary bridge |
| good_zero_invariant | good_zero | Matches intended base |
| started_pred_invariant | started_pred | **Mismatch**: Ivy concludes started(Psucc), not started(P) |
| decision_bc_started_invariant | decision_bc_started | Matches intended decision requires started phase |
| decision_bc_vote_rnd1_invariant | decision_bc_vote_rnd1 | Matches intended same-phase state origin |

"Matches intended" means textual inspection, not mechanized equivalence of the two logics.

Other audit points:
- Ivy/Lean quorum intersection is axiomatized. V1 should prove concrete finite-cardinality intersection instead.
- Ivy and Veil allow a node to enter a successor phase even when it records a binary decision. The paper returns instead. V1 models stopping after decision; document why this is a restriction of the abstract model.
- Ivy has an additional vacuous `V2 = V2` disjunct in a conjecture about coin flips; Veil comments it out. This is not relied upon in the new proof.
- The public Coq file contains safety/validity, no probabilistic liveness theorem. The paper's Section 5 gives a probabilistic argument. If additional unpublished Coq liveness proofs exist, integrate them later; do not claim they were reproduced.
- The Go fast path differs from the paper; no fast-path shortcut, decision relay, failure detector, or fixed ring-buffer implementation in V1.

## Veil reproduction

Use the CAV25 Zenodo artifact, not moving main. Artifact README identifies Lean 4.16.0 and Ivy dbe45e7. `Rabia.lean` fixes started_pred. `RabiaMore.lean` proves the additional induction theorems, reusing invariants instead of postulating the Coq interface. Its documented alternate verification path permits a specific unused weakest-precondition query to time out, proving the corresponding transition-semantics theorem separately. Inspect the logs and dependencies; do not classify an arbitrary unknown as success. `lake build` may reuse cached oleans; for a fresh reproduction force recompilation of the two targets using the artifact instructions and archive the resulting logs. Also review the Lean SMT trust setting and theorem axiom reports.

## Gate

`checks/reproduce_v0.sh` checks the exact file blobs, runs original Ivy, corrected Ivy, original Coq plus Print Assumptions, and the Veil targets separately. It has not been tested with these tools installed. A clean process exit is necessary but insufficient: manually inspect the invariant check output, any admitted facts, and the final theorem dependency reports. Do not edit the originals. The single-line patch is a proposed corrected reference, not an upstream change.
