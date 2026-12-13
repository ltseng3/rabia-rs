# Verification status — V2 checkpoint (2026-12-13)

See [V2 verification report](v2-verification-report.md) for exact source revision, CI, proof contracts, tests, negative controls, limitations and concrete refinement obligations.

- V0: original Coq reproduced, Ivy/Veil reruns open.
- V1: original abstract history/trace safety verified; pinned reference baseline on proof/v1-operational, owner review ongoing.
- V2: value-carrying Rust core implemented and tested; conditional projected-history safety and local coin availability verified; actual shared sender-row and round-rule code verified. End-to-end Replica-to-model refinement and independent review remain open. No SMR or liveness claim. See README for small-payload performance tradeoff.
- V3 and later: not started.
