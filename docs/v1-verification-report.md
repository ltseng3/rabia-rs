# V1 verification report — 2026-12-13

Verified code revision: 51a0b61565b5b515cad8d8e9726651cb44493a4b.
[GitHub Actions run 49153388448](https://github.com/ltseng3/rabia-rs/actions/runs/49153388448): both Verus and original Coq jobs succeeded.

## Machine-checked evidence

- Verus 0.2026.10.18.7d82994, Rust 1.99.1, release binary, Linux x86_64.
- `verus --no-cheating spec/weak_mvc.rs`: 30 verified, 0 errors.
- `verus --no-cheating spec/operational.rs`: 50 verified, 0 errors (includes imported history proof; not 80 independent items).
- Constructive witnesses: `theorem_nonvacuity` proves both accepting and forfeiting traces for n=3 with two active replicas; each returns twice across distinct replicas, not twice per replica.
- `python3 checks/check_verus_mutations.py`: 6/6 rejected with actual proof errors, not parser/type errors:
  lower_decision_threshold 28/2; forged_received_value 26/4; ignore_nonunknown_vote 29/1; unjustified_vote 49/1; unjustified_return 49/1; overwrite_sent_vote 48/2.
- Original public proof contracts in weak_mvc.rs match the initial candidate (a584c357a25433b2524efd186aeb3ea4f745f72d). New helpers and trigger changes do not weaken them. No custom assumes, admits, axioms or trusted protocol bodies found in either spec file.
- Source Git blobs: weak_mvc.rs e2781163504671905c586d81b68dcdb859d91869; operational.rs 451b5caea3317fb5c63cc937830fca0bf9056ad9.

## What is proved

For arbitrary finite traces satisfying the initial-state and raw operational transition predicates, agreement between all recorded Weak-MVC returns and provenance of every nonempty returned value. History lemmas also establish binary agreement, binary validity, existence of proposal-majority support for accept, and predecessor-phase starting. No fixed bound on n or the number of phases/steps; n is positive odd, n=2f+1. The model freezes n-f distinct messages per receiver/round and uses immutable sent-message rows. Common coin is an arbitrary consistent per-phase bit.

Execution induction is separate from phase induction. Old frozen certificates remain valid under monotone additions to sent histories; local new actions use old sent evidence. The transition predicate does not invoke valid_history or the global agreement theorem. The specification is a causal batch abstraction (a single local step is intended as a special case), with a separate empty-phase allocation transition. The witnesses show the relation admits real nonempty and empty outcomes.

## Limits and acceptance

This is abstract protocol safety, not verified executable SMR or transport. Need action-level simulation/refinement for the implementation (including receipts, sender provenance, actual single-event updates, crash-stop behavior and payload identity). The recovery return guard uses genuine historical majority evidence; the proof does not imply that any live node has access to it. No liveness, request deduplication, crash recovery, storage or client linearizability proof. Original Ivy and Veil reproduction remain open; Coq reproduction passed but retains its explicitly listed axioms. Human review of the model is still required.

The 2024 [Rabia errata](https://cs.nyu.edu/~apanda/classes/sp26/papers/rabia-errata.pdf) points to a recovery-liveness gap in the original binary-state algorithm. A Z3 reproduction script is in checks/check_recovery_gap.py. Local Z3 4.13.3.0 returned SAT for the specified 3-node trace (R0 crashes after state 1; R1/R2 decide 1, neither retained a frozen proposal majority). See [main scope audit](https://github.com/ltseng3/rabia-rs/blob/main/docs/v1-scope-audit.md). Do not silently change protocol semantics: candidate-carrying consensus and self-inclusive quorums require approval and a separate proof. The existing binary proof remains a useful foundation.

No autonomous subagents were invoked; separate delegation tool was unavailable. Independent reference proofs were consulted. Main retains its initial source; the verified branch is deliberately available for review rather than merged automatically.
