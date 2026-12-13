# Instructions for coding and verification agents

- Preserve `reference/sources.lock`; keep original reference proofs unchanged. Report toolchain versions, source hashes, exact commands, exit status and complete raw outputs.
- Human approval required for scope, thresholds, initial-state rule, coin semantics, recovery rules, theorem statements, refinement mapping or new assumptions.
- No assume/admit/external_body or trusted protocol bodies. Do not add public preconditions that callers cannot establish. Never make next depend on the desired safety invariant by definition.
- Treat a failed proof as evidence. Distinguish SMT timeout, trigger/typing issue, genuine counterexample, and spec mismatch.
- First reproduce V0. Separately compile/verify `spec/weak_mvc.rs`, fixing only syntax and proof steps. Next implement operational init/next and prove reachability implies valid_history. Record every remaining obligation.
- Run `checks/run_smt.sh` before and after changes. Preserve all positive witnesses and negative controls. Add Verus-level mutations to show broken thresholds, sender identity and incorrect return values invalidate the top theorem. The SMT mutations are not yet Verus mutations.
- Independent auditor checks theorem statements, nonvacuity, actual proof dependencies, and approved environmental assumptions. No release claim based solely on tool exit code or verified item count.
