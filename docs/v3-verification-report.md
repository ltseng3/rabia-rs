# V3 checkpoint: functional distributed KV and verified local application (2026-12-13)

## Reproducible evidence

All proof and Rust quality gates passed at [a40009d0](https://github.com/ltseng3/rabia-rs/tree/a40009d0da9c7924209cef67f136cccf2c56dcbd). [Proof CI 49163375859](https://github.com/ltseng3/rabia-rs/actions/runs/49163375859), [Rust and TCP CI 49163375985](https://github.com/ltseng3/rabia-rs/actions/runs/49163375985). Subsequent revision [d0cf1373](https://github.com/ltseng3/rabia-rs/tree/d0cf13731fe2dd45d16cd5195d4236c78a39dbcc) adds queue-drop diagnostics, routes cached replies through Engine::step, and adds deployment documentation. Its CI is [proof 49163540913](https://github.com/ltseng3/rabia-rs/actions/runs/49163540913) and [Rust 49163540838](https://github.com/ltseng3/rabia-rs/actions/runs/49163540838). Check exact run conclusion; no claim that a pending run passed.

Rust 1.99.1, Verus 0.2026.10.18.7d82994, vstd/macro revision 7d829946231d6413a398f6e4160cdfe951261dad, Tokio 1.48.0, Cargo-generated lockfile. All proof commands use --no-cheating.

| Proof command | Verified | Errors |
|---|---:|---:|
| spec/weak_mvc.rs | 31 | 0 |
| spec/operational.rs | 51 | 0 |
| spec/value_carrying.rs | 63 | 0 |
| src/rules.rs (lib) | 23 | 0 |
| src/sender_row.rs (lib) | 7 | 0 |
| src/kv.rs (lib) | 22 | 0 |
| spec/ledger_entry.rs | 56 | 0 |

These are verifier item counts, NOT disjoint theorem totals. Ledger root includes rules and KV; value_carrying includes prior proofs. Verus emits a warning about missing specification for an autoderived Clone impl in rules.rs; no reliance on that Clone specification was added. GitHub's Node20 actions deprecation warning is unrelated to proofs.

21 Rust tests passed in debug and release (5 unit tests, 1 KV, 1 ledger, 9 protocol, 1 schedule suite, 4 SMR tests). Existing 37,832 finite local-rule combinations and 256 deterministic core scheduling scenarios remain. New tests: actual sequential request-cache semantics, ordered ledger including no-op/replay, cross-replica operations and retry after crash, conflicting request reuse, codec malformed/truncated/trailing frames, lagging replica catch-up. Rustfmt and Clippy -D warnings passed.

Real localhost process regression (checks/tcp_smoke.py): three server processes with persistent TCP, PUT via R0, GET via R1, kill R0, DELETE via R2, cached retry with no repeated effect, conflicting request ID, concurrent clients. Additional six same-key concurrent operations checked by independent backtracking linearizability oracle respecting invocation/response intervals. Both assertions passed. This finite test is NOT a proof of linearizability, termination, or CloudLab deployment. No throughput benchmark.

17/17 Verus mutations rejected with actual proof errors (not parse/type errors): prior 13 plus wrong written KV value, repeated execution instead of cached return, out-of-order log commit, wrong GET tag. Original Coq proof still compiles; Ivy/Veil rerun open.

Source Git blobs at d0cf1373: kv.rs 2859c06872ad95c7623c1f593dbf700b284935da; ledger.rs 0352ca58619fd852ce07fcb8b23cd01fa171982e; rules.rs 7a364a28b594c5d94a1008df56e45bdd9e1688b5; sender_row.rs 87b19d6ee64bd8b8ba29704c9d5e7e57dfe42db9; smr.rs ea903edb184ab5cfd02c7ac613bb4e0375031ae7; wire.rs 4751a029b91850dde605313b7e041fe76f627992; runtime.rs 0507b333ea0549fe66791289f52169f3f125c286; Cargo.lock 82a4ca6acc14c6b40fc9bde6c4fb53b37b2804aa.

## Acceptance state

- Verified executable data structures and local consensus algorithms: actual sender-row and rule sources; generalization to 39-byte inline command checked for exact equality.
- Verified executable application: unique-key storage, deterministic read/write/delete, identity-aware result caching and at-most-once application under the local machine invariant.
- Verified executable local ledger: constructor establishes invariant; every successful commit appends exactly at next index and preserves a ghost timeline of sequential application; no-op and duplicate request have no application effect; return value matches abstract semantics; invalid slot/command rejected. No runtime copies of ghost history.
- Implemented and tested, not fully verified: Replica orchestration, full SMR engine, request origin/priority eligibility, decision provenance/forwarding/catch-up, codec, Tokio adapter, response dispatch.
- NOT proved: end-to-end executable SMR safety or client-visible linearizability; no probabilistic liveness, durable storage, process restart, batching, pipelining, production authentication, public release or performance claim.

The outstanding hard theorem is global composition. See [V3 design](v3-design.md) for explicit inductive invariants, origin proof, first-slot linearization argument and caller-precondition obligations. Need full concrete Replica projection, global causal event trace, authentic decision proof and verified Engine::step; then compose Ledger guarantees. The local Ledger contract deliberately does not assume or certify global consensus origin.

No project proof admits/custom axioms/external bodies were found in the checked kernel source; Verus standard library and toolchain remain trusted. No separate autonomous subagent delegation was available in chat. Independent protocol references, solver checks, mutation tests and actual CI were used. V1/V2 baselines preserved; no merge to main. No release license selected. V3 is an engineering and verification checkpoint, not acceptance of the complete V3 theorem.
