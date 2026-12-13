# Instructions for coding and verification agents

- Preserve `reference/sources.lock`; keep original reference proofs unchanged. Report toolchain versions, source hashes, exact commands, exit status and complete raw outputs.
- Human approval required for scope, thresholds, initial-state rule, coin semantics, recovery rules, theorem statements, refinement mapping or new assumptions.
- No assume/admit/external_body or trusted protocol bodies. Do not add public preconditions that callers cannot establish. Never make next depend on the desired safety invariant by definition.
- Treat a failed proof as evidence. Distinguish SMT timeout, trigger/typing issue, genuine counterexample, and spec mismatch.
- Preserve the verified V1 baseline (proof/v1-operational). Owner approved the value-carrying variant for V2; no other protocol changes are implicit. V0 Ivy/Veil reproduction remains open. Keep all V1, variant and executable proof gates green.
- Run `checks/run_smt.sh` before and after changes. Preserve all positive witnesses and negative controls. Add Verus-level mutations to show broken thresholds, sender identity and incorrect return values invalidate the top theorem. The Verus mutation suite is mandatory. A parser/type failure is not a successful negative control.
- Independent auditor checks theorem statements, nonvacuity, actual proof dependencies, and approved environmental assumptions. No release claim based solely on tool exit code or verified item count.

- V2: runtime rule functions and sender storage must be the same source files Verus checks and Cargo compiles. Do not add an independently maintained 'verified' replica that is not used by the actual executable.
- Prove caller preconditions and actual transitions separately from local function correctness. Do not claim end-to-end safety from verified local kernels or conditional projected-history theorems.
- Use `cargo test --locked` in debug and release, rustfmt, and Clippy with warnings denied. Commit the Cargo-generated lockfile; no silent lock regeneration in normal CI. Avoid unsafe, premature optimizations, and unbounded queues.
- Before public release, verify the exact checked source revision, document the TCB and limitations, obtain independent review and confirm licensing/attribution. Do not label experimental code production-ready.

- V3 approved scope: inline full KV requests (39 wire bytes), static membership, one active slot, crash-stop, all reads ordered, TCP/Tokio private LAN. Do not change thresholds, payload identity, learning semantics, pipeline depth or failure model without owner review.
- V3 verification acceptance requires global concrete Engine/Replica trace refinement, decision provenance, verified codec and client-observable linearizability. Verified local Ledger/KV is necessary but insufficient. Treat finite process-history checks as tests only. Maintain exact CI revision and TCB inventory. Never assume a successful local commit proves a genuine consensus decision.
