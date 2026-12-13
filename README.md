# Rabia-RS

Experimental Rust implementation and formal verification of Rabia's Weak-MVC. Based on the SOSP 2021 paper and the [value-carrying correction](https://cs.nyu.edu/~apanda/classes/sp26/papers/rabia-errata.pdf) by Wen Zhang, Aurojit Panda and Joseph Tassarotti. This branch is a research prototype, not production software or a complete SMR system.

## Scope and status

V1's original binary-state abstract proof is preserved on `proof/v1-operational` (verified revision 51a0b61565b5b515cad8d8e9726651cb44493a4b). V2 uses the value-carrying variant approved by the protocol owner. It carries the actual candidate through STATE and VOTE, eliminating FINDRETURNVALUE. It is intended initially for **small, inline 8-byte commands**, not arbitrary large requests. The extra payload bytes are replicated in consensus messages, so large commands can substantially increase network and memory costs. Future compact identifiers or external payload dissemination require a separately verified identity and data-availability contract; a bare hash is not sufficient.

The crate models one slot with static dense membership, positive odd n=2f+1, q=f+1, crash-stop assumptions, and an externally supplied consistent coin. No sockets, persistence, asynchronous runtime, SMR log, client deduplication, decision forwarding, reconfiguration, or liveness claim. The candidate implementation is **not yet fully formally verified**. See [V2 design and acceptance gates](docs/v2-design.md) and [V1 report](docs/v1-verification-report.md).

## Build and test

Pinned CI Rust: 1.99.1. The executable rule module uses the pinned Verus standard library/macros (via Cargo, with a committed lockfile); no networking, application or async dependencies. Ghost specifications are erased in the Cargo build.

```sh
cargo test --locked
cargo test --locked --release
cargo clippy --locked --all-targets -- -D warnings
cargo fmt --all -- --check
```

The API is a synchronous, single-owner state machine. Dispatch returned effects in order, deliver messages with authenticated sender identity, and retain/retry Deferred events. The host supplies the same coin bit for each slot/phase at all replicas. The core counts its own messages immediately and never waits for network loopback. No hidden future-message queue.

## Formal checks

Use Verus 0.2026.10.18.7d82994 with Rust 1.99.1.

```sh
VERUS_BIN=/absolute/path/to/verus bash checks/run_verus.sh
"$VERUS_BIN" --no-cheating spec/operational.rs
"$VERUS_BIN" --no-cheating spec/value_carrying.rs
"$VERUS_BIN" --no-cheating --crate-type=lib src/rules.rs
"$VERUS_BIN" --no-cheating --crate-type=lib src/sender_row.rs
VERUS_BIN="$VERUS_BIN" python3 checks/check_verus_mutations.py
bash checks/run_smt.sh
```

The V1 proofs establish abstract safety for the original binary-state history and trace model; that is **not** yet an executable proof of the value-carrying implementation. The relational value-carrying proof establishes payload provenance, candidate uniqueness and local coin availability. The actual sender-indexed quorum storage and round rules are verified from the same source Cargo compiles. Full concrete-state-to-model refinement remains open. See the [V2 verification report](docs/v2-verification-report.md) for the exact checked revision and evidence. Original Coq reproduction passed; Ivy and Veil reruns remain open. See [V0 audit](docs/v0-audit.md) and [original proof argument](docs/proof.md).

## Public-release discipline

No claims beyond machine-checked evidence. Preserve the reviewed specification, pin toolchains, keep exact commands and logs, test negative controls, and review all assumptions. Licensing and contributor attribution must be confirmed before a public package release; no license is implicitly chosen by this branch.
