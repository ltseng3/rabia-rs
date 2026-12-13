# V2 checkpoint — value-carrying Weak-MVC (2026-12-13)

## Exact reproducible evidence

Source revision: [27261a70](https://github.com/ltseng3/rabia-rs/tree/27261a70ba8d70d7a3a96f38423b7b029591a55f).
Proof and mutation evidence for the identical proof sources: [run 49156321915](https://github.com/ltseng3/rabia-rs/actions/runs/49156321915) (commit ece6743, before a formatting-only change in replica.rs). [Final revision proof run](https://github.com/ltseng3/rabia-rs/actions/runs/49156359274). [Final Rust quality run](https://github.com/ltseng3/rabia-rs/actions/runs/49156359203).

- Rust 1.99.1; Verus 0.2026.10.18.7d82994; vstd and macro crates pinned to 7d829946231d6413a398f6e4160cdfe951261dad, Cargo-generated lockfile committed.
- `verus --no-cheating spec/weak_mvc.rs`: 31 verified, 0 errors.
- `verus --no-cheating spec/operational.rs`: 51 verified, 0 errors (includes history proof).
- `verus --no-cheating spec/value_carrying.rs`: 63 verified, 0 errors (includes both previous proofs).
- `verus --no-cheating --crate-type=lib src/rules.rs`: 22 verified, 0 errors.
- `verus --no-cheating --crate-type=lib src/sender_row.rs`: 7 verified, 0 errors.
- `cargo test --locked` and `cargo test --locked --release`: 15 tests each, all passed. `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings`: passed.
- Independent exhaustive test oracles: 26,365 VOTE rows/threshold combinations; 9,100 STATE combinations; 2,367 PROPOSAL combinations; total 37,832. These are test cases over finite alphabets and row lengths 1–5, not an exhaustive distributed model.
- 256 deterministic asynchronous delivery scenarios (3/5 replicas, delayed/deferred/duplicate deliveries and some stopped receivers). They assert safety for observed decisions, not that every scenario terminates.
- Direct regressions: original recovery-gap scenario, coin 0 and 1, fast forfeit vs command zero, known vote forwarding, early-message retry, invalid context, conflicting duplicates/candidates, membership and phase exhaustion.
- 13/13 proof mutations rejected with substantive Verus proof errors, not parser/type failures: six V1 mutations, missing self vote, fabricated initial candidate, premature executable decision, ignored known-vote conflict, duplicate count increment, overfilled quorum, discarded candidate on unknown vote.
- Source audit: original public V1 safety contracts unchanged; no custom assume/admit/axiom/external_body in the five proof source files; no unsafe in the project runtime modules (crate forbids unsafe).
- Git blobs at the checked revision: weak_mvc.rs fb8a74d92fb4bed6a559a61ea96e58688f237cfd; operational.rs b5fdd483a0cf8bfe8ff012aee08b7b88f3c6b16f; value_carrying.rs d0c61c819c2a4a87a8fffc6a31f42041f16a319f; rules.rs 11ace912ca343afb6f240fedf47cb23087c32b3d; sender_row.rs 87b19d6ee64bd8b8ba29704c9d5e7e57dfe42db9; replica.rs deb2617cee6c127a2ddce744b22208afd2f904a2.

## What is actually proved

1. V1 binary abstract history/trace safety, as before.
2. Relational value-carrying safety: for a valid projected binary history and local payload annotations, all actual decisions agree and each accepted payload has genuine proposal-majority support. The local coin lemma proves that the candidate exists in the frozen STATE quorum when all VOTEs are unknown and self is included. This does not prove that a concrete execution produces the projection/annotations.
3. The same executable source used in the native Cargo crate has checked contracts for:
   - sender-row construction, self receipt, immutable first per-sender recording, exact occupancy accounting, rejection of overfill/out-of-bounds and readiness;
   - actual payload equality, proposal unanimity, candidate extraction, STATE vote and candidate retention, VOTE resolution, including malformed input results.
   The constructor and record proof establish the storage invariant inductively; callers in the ordinary Rust replica have not yet been mechanically verified.
4. Runtime integration is tested, not yet end-to-end formally verified. Do not label the entire crate verified.

## Design choices

One Weak-MVC slot, static positive odd n=2f+1, first q=f+1 distinct messages, self included structurally in all collectors, full inline u64 commands. Threshold is >=q (errata text's strict >q cannot succeed with exact q); zero command distinct from Empty. Zero-based phases. A consistent coin is supplied by host. No FINDRETURNVALUE. Larger payloads can incur substantial wire and memory amplification; a compact-ID variant requires separate identity/data-availability proof and profiling. No unbounded queue; deferred messages explicitly returned to host. One owner per instance, no unsafe/locks/I/O, bounded sender row, fail-closed overflow. The Verus macro/vstd dependency is used to compile the exact checked source with Cargo; no separate verified algorithm. No performance measurements or production-readiness claims.

## Remaining V2 acceptance obligations: concrete refinement

- Define a ghost view of the actual Replica stage, slot, phase, sender row, retained candidate and effect sequence. Keep historical send/receipt records in ghost state only. Expose SenderRow's verified contracts through the wrapper; prove constructor and record calls meet preconditions.
- Prove the three local rules map full values to the binary rules under the inductive invariant of a unique majority-supported candidate. Establish candidate support before erasure; do not assume global uniqueness or annotations_ok from the caller. Prove payload annotation preservation on actual events.
- Prove Replica::new and each receive/coin action preserve the ghost relation and generate allowed abstract transitions (or stutter). Include duplicate/wrong-context/early/stale paths, self-injection, freeze and phase advance, one-node multiple ordered effects, terminal decisions and fail-closed errors. Connect actual emitted effects and returned decisions to the trace theorem. Avoid assuming valid_history as an executable precondition.
- Add direct executable-to-model negative controls and independently review the refinement mapping. Future runtime must authenticate sender/slot, dispatch effects in order, retry deferred messages, supply consistent coin and not restart a crashed identity in the same instance. Those host obligations will need their own proof/contract.
- V0 original Coq compilation passed; original/corrected Ivy and Veil execution remain open. No probabilistic liveness, decision dissemination, SMR composition/linearizability, crash recovery, storage or network verification yet. Independent agent review and license approval still needed.

TCB includes Rust compiler and standard library, Verus/SMT and vstd specs of Vec/slices, allocator/process behavior, and approved model assumptions. The project-level proofs use no custom trusted protocol bodies. All CI raw logs and proof artifacts are linked above. No separate autonomous subagent was available in this chat; the checks used independent reference proofs and actual CI. V2 is a substantial implementation/verification checkpoint, NOT accepted as full executable refinement.
