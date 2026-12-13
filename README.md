# Rabia-RS V3 — experimental distributed KV

Research implementation of Rabia's value-carrying Weak-MVC and in-memory state-machine replication. The original SOSP 2021 Rabia paper and [2024 errata](https://cs.nyu.edu/~apanda/classes/sp26/papers/rabia-errata.pdf) are the protocol references. V1 and V2 remain on their respective review branches; V3 is **not yet fully formally verified** or production-ready.

## Scope

- Static odd n=2f+1, q=f+1, crash-stop, one active slot, one request per proposal, all reads ordered.
- Actual inline 39-byte command encoding (client ID, sequence, proxy sequence, proxy ID, operation, u32 key, u64 value). No payload hashes or FINDRETURNVALUE. Larger payloads amplify communication; compact IDs require separate identity and availability proof.
- Persistent TCP/Tokio on a private, trusted experiment network; no cryptographic peer or client authentication. Never expose to untrusted networks. A cluster ID, common coin seed, membership size, sender, recipient and configured source IP are checked at handshake; these checks do not establish authentication against malicious peers.
- No disk durability, restarting crashed replicas, snapshots, reconfiguration, batching or pipelining. One new cluster identity per fresh deployment. No probabilistic liveness claim.
- Exact source/build/verification evidence and exclusions: [V3 report](docs/v3-verification-report.md), [V3 design and proof obligations](docs/v3-design.md).

## Build

Rust 1.99.1, pinned Verus vstd/macros, Tokio 1.48.0, committed Cargo lockfile.

```sh
cargo test --locked
cargo build --locked --release --bins
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
```

Verus is not required for normal server/client builds. Proof-only history and snapshots erase in Cargo. CI tests debug/release and real localhost processes.

## Run three localhost replicas

Use [deploy/localhost/cluster.conf](deploy/localhost/cluster.conf). Start these in separate terminals, from repository root:

```sh
target/release/rabia-server deploy/localhost/cluster.conf 0
target/release/rabia-server deploy/localhost/cluster.conf 1
target/release/rabia-server deploy/localhost/cluster.conf 2
```

Then in another terminal:

```sh
target/release/rabia-cli 127.0.0.1:8000 1 1 put 42 100
target/release/rabia-cli 127.0.0.1:8001 1 2 get 42
target/release/rabia-cli 127.0.0.1:8002 1 3 delete 42
target/release/rabia-cli 127.0.0.1:8001 1 1 put 42 100
target/release/rabia-cli 127.0.0.1:8002 1 4 get 42
```

Expected outputs: none, 100, 100, none, none. PUT/DELETE return previous value; GET returns current value. Reuse the *same* client ID and sequence only for the same logical request, even across replicas. Reusing an executed ID for a different operation returns conflict. Different clients must use different IDs. A timeout means unknown outcome; retry with the same ID. Kill one server and continue with the remaining quorum; do not restart it with lost volatile state.

For CloudLab, replace addresses in the example with the three nodes' experiment-network IPs. Use the identical file and binaries on all machines and distinct replica IDs; bind to the private experiment LAN, not a public address. See [deployment instructions](deploy/README.md).

## Formal checks

Install Verus 0.2026.10.18.7d82994 / Rust 1.99.1; set VERUS_BIN to the absolute verifier binary.

```sh
bash checks/run_verus.sh
"$VERUS_BIN" --no-cheating spec/operational.rs
"$VERUS_BIN" --no-cheating spec/value_carrying.rs
"$VERUS_BIN" --no-cheating --crate-type=lib src/rules.rs
"$VERUS_BIN" --no-cheating --crate-type=lib src/sender_row.rs
"$VERUS_BIN" --no-cheating --crate-type=lib src/kv.rs
"$VERUS_BIN" --no-cheating spec/ledger_entry.rs
python3 checks/check_verus_mutations.py
```

The V1 proof establishes abstract history and trace safety; V2 value-carrying proof is conditional on concrete-to-history refinement. V3 verifies executable quorum/rule kernels, request conversion, sequential KV, deduplication and ordered local log application. The global SMR engine, decision authenticity, full Replica refinement, complete codec proof and client-visible linearizability proof remain outstanding. The localhost process test and finite linearizability check are empirical evidence only. No trusted project proof bodies or hidden axioms are allowed.

## Release discipline

See AGENTS.md. Public package release remains disabled. Independent review, licensing and contributor attribution are open.

## Experimental transport optimization (dev/v3-persistent-io)

Client sessions now support repeated requests and bounded groups of up to 64 requests on one TCP connection. Legacy clients remain compatible. A client group uses a three-byte header (tag 6, big-endian u16 count), followed by ordinary request frames; replies follow submission order. No group atomicity: each request is ordered in its own consensus slot and may complete independently. Peer writers optionally coalesce up to `RABIA_PEER_BATCH` (1–64, default 1) already queued frames into a single write, without waiting to fill a group. This is transport batching, NOT consensus batching. The core/ledger proof source is unchanged; the runtime and new session framing are tested, not formally verified. See `checks/persistent_smoke.py`.

## Experimental consensus batching (dev/v4-consensus-batching)

Set `RABIA_CONSENSUS_BATCH=1..32` (default 1) on every server. The proxy splits each client transport group into immutable batches of up to that size. A single client request remains a singleton; this version does not yet coalesce across sessions or wait on a batching timer. One nonempty consensus slot executes one batch in order with per-request deduplication. Full payloads are carried through STATE/VOTE; fixed inline padding is not sent on the wire. All replicas must use this branch (peer protocol RB04, incompatible with RB03); client protocol is unchanged.

Set `RABIA_STATS=1` for cumulative per-replica counters emitted approximately once per second: installed/nonempty/empty slots, batch_entries, new_requests, local_decisions/local_fast/local_slow/local_phases, coin_requests, learned. Use one replica's installed counters (not their sum); phase statistics describe only actual local decisions, not learned ones.

Exact batch equality and ordered sequence execution are checked by Verus. The batch builder, codec, batch-ledger wrapper and global SMR/Replica refinement remain unverified. Fixed-capacity inline storage is deliberate for this experiment and increases memory/copy costs even at batch size 1. No batching across consensus slots, no pipelining, no liveness proof. Benchmark against the same binary at consensus batch size 1 with the same client group size and concurrency.

## Parallel runtime experiment (dev/v4-parallel-runtime)

The server uses four ownership domains: one ordering thread (Weak-MVC, pending batches, decided log), one application thread (ordered KV and result cache), one client I/O runtime, and one peer I/O runtime. Both I/O runtimes support configurable workers. With worker count 1, the runtime uses one current-thread executor; greater counts add that many Tokio workers plus the coordinator thread. Peer broadcasts are encoded/framed once and shared by immutable reference-counted buffers. The client response wire format and RB04 peer protocol are unchanged. No concurrent Weak-MVC instances yet.

- `RABIA_CLIENT_WORKERS=1` and `RABIA_PEER_WORKERS=1`: I/O worker settings (1..64).
- `RABIA_APP_WINDOW=64`: bounded application work queue (1..4096 entries, including registrations and maintenance; not a strict bound on decided-minus-applied during a single ordering step). Application work is never silently dropped; backpressure blocks the ordering owner.
- `RABIA_STATS=1`: `installed` and `new_requests` now describe decisions/unique ordered IDs; `applied` and `executed` describe actual application progress (approximate sampled counters). Never sum replicated decisions across replicas.
- Allocate four distinct physical cores per replica to test the default split. Pin the process to a CPU set, not one CPU; the OS schedules the individual threads. Larger worker pools may need additional cores. Use identical core allocations for baseline comparisons.

Ordering emits Apply messages in increasing slot order, and the application owns the only authoritative result cache. Client registrations and Apply messages use a single FIFO producer, so registration can precede or follow the corresponding application without losing the correct reply. The application checks slot continuity and executes each batch sequentially with per-ID deduplication. Cached retry results are returned by the application, not the ordering owner. Worker failure is process-terminal in the server binary; no volatile-state restart. The public serve entry is intended for the process lifecycle, not a restartable embedded service.

The local append-only decision log and application cursor/sequence are checked by Verus; global ordering/Replica refinement, ordered-ID index, FIFO channel composition, decision authenticity, wire codec, response routing and end-to-end linearizability remain outstanding. The separate owners and real TCP tests are not a concurrency proof. Tokio channels, runtime, OS, allocation and standard-library contracts remain trusted. No performance or liveness guarantee.
