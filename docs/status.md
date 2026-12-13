# Acceptance status

## First real CI run (2026-12-13)

[Run 49148121681](https://github.com/ltseng3/rabia-rs/actions/runs/49148121681), commit a584c357a25433b2524efd186aeb3ea4f745f72d.

- V0 original Coq proof: reproduced with Coq 8.18.0; five Print Assumptions commands succeeded. Assumptions remain, including the known started_pred mismatch. Ivy and Veil reproduction remain open.
- V1 Verus toolchain: installed successfully (0.2026.10.18.7d82994, Rust 1.99.1). Candidate typechecked; 22 verified, 6 proof errors. Exit 1. Original failing source retained on main.
- V1 first proof-only repair: branch proof/v1-initial-repairs, commit a4bb2a7738bb9ba424f6e27eeb9dbd9e9ea00784, [run 49148354596](https://github.com/ltseng3/rabia-rs/actions/runs/49148354596). No acceptance until results reviewed.
- V1 SMT results: checkpoint logs in evidence/; scripts imported and regenerate all queries and witnesses.
- V1 raw init/next reachability proof: open.

- Second CI run: 27 verified, 1 error (vote_support). [Run 49148354596](https://github.com/ltseng3/rabia-rs/actions/runs/49148354596).
- Third CI run: same result. [Run 49150673551](https://github.com/ltseng3/rabia-rs/actions/runs/49150673551).
- Fourth attempt: isolate state_vote_evidence and adjust only the quantifier trigger. [Run 49150986726](https://github.com/ltseng3/rabia-rs/actions/runs/49150986726). 28 verified, 1 error; vote_support fixed; remaining error is locked_decisions (opposite-vote witness).

- Fifth attempt: explicit Option reasoning at the locked_decisions witness. [Run 49151072872](https://github.com/ltseng3/rabia-rs/actions/runs/49151072872), commit 61981fb1a1ff4ae4d687dbc631fd54c39840efed; 28 verified, 1 error in binary_validity. locked_decisions passed.

- Sixth attempt: use a proved locked_at accessor for locked-row quantifier instantiation, adjust the trigger on locked (no logical change). [Run 49151159241](https://github.com/ltseng3/rabia-rs/actions/runs/49151159241), commit 346c9dca42fd18c7d189468060ac88181765c1e7; result pending at time of this entry.

Neither V0 nor V1 is accepted. A successful history proof alone does not establish reachability or executable refinement. Full historical generated SMT queries/models remain in the original checkpoint archive and can be regenerated with checks/run_smt.sh. CI logs are evidence only after inspecting their results.
