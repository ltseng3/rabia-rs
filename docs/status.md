# Verification status (2026-12-13)

## V1: abstract model safety verified; review pending

Verified development revision: [51a0b615](https://github.com/ltseng3/rabia-rs/tree/51a0b61565b5b515cad8d8e9726651cb44493a4b).
[Successful CI run 49153388448](https://github.com/ltseng3/rabia-rs/actions/runs/49153388448).

- Original binary-state Weak-MVC history safety: 30 verified, 0 errors.
- Operational model including history proof, initialization, transition preservation, trace induction and two constructive 3-replica witnesses: 50 verified, 0 errors.
- Six independent proof mutations: all rejected with proof errors.
- Original Coq file compiled on Coq 8.18.0 and Print Assumptions succeeded; original/corrected Ivy and Veil execution remain open.
- Verus 0.2026.10.18.7d82994, Rust 1.99.1, --no-cheating.
- Read [scope audit](v1-scope-audit.md) and [verification report on development branch](https://github.com/ltseng3/rabia-rs/blob/proof/v1-operational/docs/v1-verification-report.md).

The verified model concerns one slot, static n=2f+1, authentic distinct sender messages and a consistent arbitrary phase coin. The new trace theorem is over raw init/next, not a precondition assuming agreement. It uses a causal batch abstraction; implementation-level action simulation/refinement and explicit crash-stop scheduling are still open.

The 2024 Rabia errata describes a FINDRETURNVALUE recovery-liveness gap; independently reproduced in a bounded Z3 history. The original safety theorem is unaffected. No change to algorithm semantics has been approved. Need protocol-owner review of value-carrying variant or another availability mechanism before V2. Liveness and SMR linearizability are not proved.

## Review and version control

Main retains initial source for reproducibility. Verified source lives on proof/v1-operational. Do not infer main CI is green from the branch result. No automatic merge.

Initial history proof CI: 22 verified / 6 errors. Intermediate runs reduced errors; the sixth run [49151159241](https://github.com/ltseng3/rabia-rs/actions/runs/49151159241) passed with 30/0. Operational runs [49152968700](https://github.com/ltseng3/rabia-rs/actions/runs/49152968700) and [49153218282](https://github.com/ltseng3/rabia-rs/actions/runs/49153218282) passed with 45/0 and 50/0 respectively. Final CI includes mutation checks. See linked report for exact evidence.

V0: partially complete. V1: machine-checked abstract proof complete for stated scope, pending semantic review. V2: not started.
