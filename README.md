# Rabia-RS V0/V1 — first verification checkpoint

## Current research branches (2026-12-13)

**V3 distributed KV checkpoint:** [dev/v3-kv-smr](https://github.com/ltseng3/rabia-rs/tree/dev/v3-kv-smr) runs a three-replica TCP/Tokio in-memory KV service. Executable KV, deduplication and ordered local ledger application are machine-checked; global SMR/Replica refinement, decision provenance, wire codec proof and client-visible linearizability remain open. See the [V3 README](https://github.com/ltseng3/rabia-rs/blob/dev/v3-kv-smr/README.md) and [verification report](https://github.com/ltseng3/rabia-rs/blob/dev/v3-kv-smr/docs/v3-verification-report.md). Not production-ready.

The main branch retains the initial checkpoint for reproducibility; the current work is on review branches. [V1 verified abstract proof](https://github.com/ltseng3/rabia-rs/tree/proof/v1-operational) and [V2 value-carrying Rust implementation](https://github.com/ltseng3/rabia-rs/tree/dev/v2-value-carrying) are available with successful CI and detailed reports. V2 carries actual inline 8-byte commands through STATE and VOTE and removes FINDRETURNVALUE. This simplifies small-payload consensus; large payloads increase communication and memory costs. A compact-ID variant would require a separate identity/data-availability proof. V2 local executable kernels and the conditional projected-history proof are verified, but full concrete Replica refinement remains open. See the [V2 README](https://github.com/ltseng3/rabia-rs/blob/dev/v2-value-carrying/README.md) and [verification report](https://github.com/ltseng3/rabia-rs/blob/dev/v2-value-carrying/docs/v2-verification-report.md).

## Historical checkpoint description

This package contains a reference-proof audit, an uncompiled Verus candidate specification and proof, two executable SMT verification suites, exact SMT-LIB queries and SAT counterexample witnesses. See `docs/status.md` first. Neither V0 nor V1 is fully accepted yet.

## Run the checks that were actually run here

```sh
bash checks/run_smt.sh
```

Requires Python 3 and a system libz3 (`libz3.so.4` on Linux); no pip packages needed. Alternatively run the generated `.smt2` files using a Z3 binary. Each query's expected status is in the corresponding Python runner. Successful reproduction should obtain 15/15 and 11/11 expected results. SAT negative controls intentionally exhibit counterexamples; an UNSAT on a mutation is a failure. UNKNOWN is a failure. Logs and witnesses are saved in `evidence/`.

## Reproduce V0 on an internet-connected build host

Fetch the exact reference sources in `reference/sources.lock`, install Ivy and Coq/Rocq, and use the pinned CAV25 Veil artifact with its toolchain. Then run:

```sh
bash checks/reproduce_v0.sh /path/to/rabia /path/to/veil
```

Inspect original and corrected Ivy logs separately, Coq assumptions, and the Veil theorem reports (including the documented fallback for one unused WP query). See `docs/v0-audit.md`. The V0 script is prepared, not tested with these installed tools.

## Verus candidate

```sh
VERUS_BIN=/absolute/path/to/verus bash checks/run_verus.sh
```

Start with ReFlex's documented Verus pin or an approved compatible version. Record exact version and source hash. Never use `--no-verify` for acceptance. The candidate has not been compiled, so syntax and proof obligations must be repaired against the real checker. Keep the specification/claims fixed unless the protocol owner approves a change. Add and prove reachability over raw events before closing V1.

## Review order for the protocol owner

1. `docs/proof.md` — scope, protocol choices, mathematical proof and gaps.
2. `spec/weak_mvc.rs` — `initial_ok`, `phase_ok`, `advance_ok`, `return_ok`, `valid_history`, the agreement and validity statements.
3. `docs/v0-audit.md` — precise original proof discrepancy.
4. `evidence/histories/mutation_decision_threshold.witness.txt` and `mutation_duplicate_votes.witness.txt` — example safety failures under deliberately incorrect changes.

For V2 the executable core should refine the same approved raw event specification, using explicit sender-indexed quorum collectors and immutable proposal identities. Do not proceed to implementation performance work until the V1 proof gate is closed.
