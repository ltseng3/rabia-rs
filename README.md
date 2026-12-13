# Rabia-RS — experimental parallel distributed KV (V4)

Research implementation of Rabia's value-carrying Weak-MVC and in-memory state-machine replication. The original SOSP 2021 Rabia paper and [2024 errata](https://cs.nyu.edu/~apanda/classes/sp26/papers/rabia-errata.pdf) are the protocol references. V1 and V2 remain on their respective review branches; V3 and V4 are **not yet fully formally verified** or production-ready. This branch is the V4 parallel-runtime experiment; the earlier branches are retained as baselines.

## Scope

- Static odd n=2f+1, q=f+1, crash-stop, one active slot, immutable batches of 1–32 requests per nonempty proposal, all reads ordered.
- Full inline value-carrying commands (client ID, sequence, proxy sequence, proxy ID, operation, u32 key, u64 value). The singleton request body is 39 bytes before framing; RB04 peer batches add a count and 29 bytes per additional request. No payload hashes or FINDRETURNVALUE. Larger payloads amplify communication; compact IDs require separate identity and availability proof.
- Persistent TCP/Tokio on a private, trusted experiment network; no cryptographic peer or client authentication. Never expose to untrusted networks. A cluster ID, common coin seed, membership size, sender, recipient and configured source IP are checked at handshake; these checks do not establish authentication against malicious peers.
- No disk durability, restarting crashed replicas, snapshots, reconfiguration or consensus pipelining. One new cluster identity per fresh deployment. No probabilistic liveness claim.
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
"$VERUS_BIN" --no-cheating spec/batch_apply_entry.rs
python3 checks/check_verus_mutations.py
```

The V1 proof establishes abstract history and trace safety; V2 value-carrying proof is conditional on concrete-to-history refinement. V3 verifies executable quorum/rule kernels, request conversion, sequential KV, deduplication and ordered local log application. The global SMR engine, decision authenticity, full Replica refinement, complete codec proof and client-visible linearizability proof remain outstanding. The localhost process test and finite linearizability check are empirical evidence only. No trusted project proof bodies or hidden axioms are allowed.

## Release discipline

See AGENTS.md. Public package release remains disabled. Independent review, licensing and contributor attribution are open.

## Experimental transport optimization (dev/v3-persistent-io)

Client sessions now support repeated requests and bounded groups of up to 64 requests on one TCP connection. Legacy clients remain compatible. A client group uses a three-byte header (tag 6, big-endian u16 count), followed by ordinary request frames; replies follow submission order. No transport-group atomicity: on that historical branch each request occupied its own consensus slot. On V4 the proxy can order multiple requests in one slot. The client adapter buffers all group responses until the group finishes. Peer writers optionally coalesce up to `RABIA_PEER_BATCH` (1–64, default 1) already queued frames into a single write, without waiting to fill a group. This is transport batching, NOT consensus batching. The core/ledger proof source is unchanged; the runtime and new session framing are tested, not formally verified. See `checks/persistent_smoke.py`.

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


### Ownership and concurrency design

```mermaid
flowchart TD
    C[Clients] <--> IO[Client I/O runtime]
    IO -->|Validated requests + reply handles| O[Ordering owner: Weak-MVC + decided log]
    O <-->|Peer messages / outbound effects| P[Peer I/O runtime]
    P <--> R[Other replicas]
    O -->|FIFO registration and ordered Apply| A[Application owner: KV + dedup]
    A -->|One-shot result channels| IO
```

| Domain | Mutable state owned | Parallelism |
|---|---|---|
| Ordering | Weak-MVC, pending immutable batches, ordered-ID index, append-only decided log | One dedicated OS thread |
| Application | KV state, authoritative result cache, waiter registrations, applied cursor | One dedicated OS thread |
| Client I/O | TCP sessions, parsing and response transmission | Configurable Tokio workers |
| Peer I/O | TCP sessions, framing, encoding/decoding and outbound dispatch | Configurable Tokio workers |

A single producer sends both registration and Apply work to the application FIFO. Ordering can advance to slot s+1 while the application executes slot s. A client reply is produced only after application execution, or from the authoritative cache for an already executed ID. Conflicting ID reuse returns IdConflict. Decided and applied counts are different watermarks; the intended invariant is applied <= decided. A full application queue backpressures ordering rather than losing decisions. Outbound peer queues retain the previous explicitly lossy/replayed transport semantics. A single encoding per broadcast is shared across peer writers using immutable Arc buffers. No shared mutable consensus state, no unsafe Rust introduced, no concurrent consensus instances. This is stage-level overlap, not multi-slot consensus pipelining. Thread placement within each replica CPU set is left to Linux.

### Verification checkpoint (2026-12-13)

Exact code revision: [107d48a6](https://github.com/ltseng3/rabia-rs/tree/107d48a6fd11ff0eb66fc819c9511176f1100033). Both [Rust CI](https://github.com/ltseng3/rabia-rs/actions/runs/49170295695) and [proof CI](https://github.com/ltseng3/rabia-rs/actions/runs/49170295707) passed. All 26 Rust tests passed in debug and release, rustfmt and Clippy passed, and real three-process TCP regression tests passed, including two client and two peer workers, an application queue of capacity one, retries, conflicting IDs, concurrent same-key history checks and one crash. All 23 proof mutation controls were rejected.

| Verus target (same-source executable where applicable) | Verified items | Errors |
|---|---:|---:|
| Abstract value-carrying consensus (includes earlier proofs) | 63 | 0 |
| Executable consensus rules/full-batch equality | 28 | 0 |
| Sender-indexed quorum storage | 7 | 0 |
| Sequential KV/dedup | 23 | 0 |
| Ledger entry (includes actual DecidedLog, KV and rules) | 69 | 0 |
| Batch application (includes actual OrderedMachine and KV) | 30 | 0 |

Counts overlap; do not add them as independent theorems. All use --no-cheating. New machine-checked contracts: append-only decided log at the correct next index; application rejects wrong/duplicate slots without changing state; successful apply advances the cursor exactly once and executes the batch sequentially with per-request deduplication. These are local contracts, not proofs of the authenticity of incoming decisions. Channel composition, ordered-ID index, global concrete Replica/Orderer refinement, codec, response routing and end-to-end linearizability remain open. Tokio/OS/channel semantics and standard library contracts are trusted; no probabilistic termination, durability, recovery or performance guarantee. Earlier Ivy/Veil reruns remain open. The original Coq reproduction still passes.

## Single-machine CloudLab benchmark

The executable [bench-rabia-parallel.sh](bench-rabia-parallel.sh) builds the release server, starts real localhost replica processes, drives the binary client protocol, records raw samples and terminates processes after each trial. Linux, Bash, Python >=3.11, taskset and lscpu are required. Cargo uses the committed lockfile.

```bash
git fetch origin
git switch dev/v4-parallel-runtime
git pull --ff-only
./bench-rabia-parallel.sh
```

Defaults: three replicas, four physical cores per replica, one separate client core, 32 clients, transport groups of 32, consensus batches 1/4/8/16/32, five trials, two seconds warm-up, five seconds measurement, 50% GET / 50% PUT and 64 keys. The default requires 13 available physical cores; the script checks the actual allowed CPU topology rather than assuming a particular CloudLab model. It assigns disjoint physical-core representatives, not SMT siblings, to replica processes and the client. No per-thread pinning.

```bash
# Quick functional/performance trial, then scale.
REPLICAS=3 CORES_PER_REPLICA=4 BATCHES=32 CONSENSUS_BATCHES=8 TRIALS=1 ./bench-rabia-parallel.sh

# Same workload and executable, different CPU allocations.
for cores in 1 2 4; do
    REPLICAS=3 CORES_PER_REPLICA=$cores BATCHES=32 \
    CONSENSUS_BATCHES="8 32" CLIENTS=32 TRIALS=5 \
    OUT="parallel-cores-$cores" ./bench-rabia-parallel.sh
done

# More I/O workers (allocate sufficient physical cores).
RABIA_CLIENT_WORKERS=2 RABIA_PEER_WORKERS=2 CORES_PER_REPLICA=8 \
REPLICAS=3 BATCHES=32 CONSENSUS_BATCHES=32 TRIALS=5 ./bench-rabia-parallel.sh
```

| Setting | Meaning |
|---|---|
| REPLICAS | Space-separated odd replica counts; defaults to 3 |
| BATCHES | Transport group sizes; 0 reconnects per request, 1 persistent singleton, 2–64 persistent groups |
| CONSENSUS_BATCHES | Maximum operations per consensus batch (1–32); actual occupancy depends on the transport group |
| CORES_PER_REPLICA | Distinct physical cores per server process |
| CLIENTS, TRIALS, WARMUP, SECONDS_RUN | Closed-loop concurrency, repetitions, warm-up and timed interval |
| SERVER_CPUS, CLIENT_CPU | Optional explicit physical CPU representatives; server list is comma-separated |
| RABIA_CLIENT_WORKERS, RABIA_PEER_WORKERS | Independent I/O runtime sizes |
| RABIA_APP_WINDOW, RABIA_PEER_BATCH | Application queue capacity and peer-write coalescing |
| OUT, SKIP_BUILD | Output directory and optional reuse of an existing executable |

Results: environment.txt (revision, dirty state, CPU topology and settings), results.csv, per-trial cluster.conf, replica logs and protocol-samples.csv. Use a fresh OUT directory for each experiment. Throughput counts successful responses during the timed window, not slots. Latency is client-observed group submission to response (the server currently holds group replies until the entire group completes). Late means a successful response after the measurement deadline; excluded from throughput and latency. Failed trials are reported separately. Queue-drop totals are reported diagnostics, not a guarantee of no message loss. Protocol samples are cumulative, including warm-up, not exact timed-window deltas. R0 installed/empty/nonempty, occupancy, local fast-path fraction (first-phase decisions among actual local decisions, excluding learned slots), coin use and application lag are sampled; do not sum replicated counts. Compare throughput and throughput per allocated core. A fixed number of outstanding operations is CLIENTS * max(1, transport batch). Use the same batch size, workload, CPU allocation and executable for controlled comparisons.

## Historical benchmark results (user-reported CloudLab measurements)

These results precede the parallel-runtime change. They are user-provided terminal output, not CI measurements. Exact hardware details/raw CSV and exact run revisions were not supplied in the conversation; branch labels identify the experiment families, not certified commit pins. Do not treat the microbenchmark as distributed throughput or infer a bottleneck from throughput alone. No measured V4 parallel-runtime result yet.

### Synthetic Weak-MVC core (five trials, 10 million slots/trial)

Single core, synthetic no-contention fast path, no actual networking/SMR. Median slots/sec/core:

| Configured replicas | Slots/s/core |
|---:|---:|
| 1 | 6,801,512 |
| 3 | 3,432,192 |
| 5 | 2,832,935 |
| 7 | 2,419,665 |
| 9 | 2,110,012 |

### V3 real TCP KV, one core per replica, reconnect per request

32 concurrent clients; five successful trials per configuration.

| Replicas | Median ops/s | p50 ms | p99 ms |
|---:|---:|---:|---:|
| 1 | 3256.60 | 8.000 | 8.920 |
| 3 | 2322.00 | 13.562 | 18.300 |
| 5 | 1597.20 | 19.441 | 27.223 |
| 7 | 1193.60 | 27.535 | 36.094 |
| 9 | 922.40 | 36.537 | 46.784 |

### V3 persistent I/O comparison (dev/v3-persistent-io)

32 outstanding requests, five successful trials per configuration. Source directory reported by user: bench-io-20261213-142352.

| Replicas | Reconnect ops/s | Persistent ops/s | Reconnect p50 ms | Persistent p50 ms | Reconnect p99 ms | Persistent p99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3228.20 | 3940.80 | 8.099 | 8.185 | 8.942 | 12.050 |
| 3 | 2585.60 | 2625.20 | 12.182 | 12.093 | 17.240 | 16.912 |
| 5 | 1894.40 | 1945.40 | 16.487 | 16.120 | 23.240 | 23.200 |
| 7 | 1485.40 | 1509.60 | 21.747 | 21.421 | 29.807 | 29.647 |
| 9 | 1187.80 | 1199.40 | 28.161 | 27.923 | 37.346 | 37.069 |

### V3 transport grouping (three replicas, 32 clients, five trials)

One request per consensus slot; no consensus batching.

| Transport group | Maximum in flight | Median ops/s | p50 ms | p99 ms |
|---:|---:|---:|---:|---:|
| 1 | 32 | 2550.60 | 12.408 | 17.572 |
| 4 | 128 | 2566.40 | 49.613 | 63.295 |
| 8 | 256 | 2560.00 | 99.538 | 123.318 |
| 16 | 512 | 2566.40 | 196.802 | 240.972 |
| 32 | 1024 | 2540.80 | 393.422 | 477.877 |

All reported trials succeeded with zero errors and reported outbound drops. Throughput is essentially flat while group-observed latency rises with outstanding requests. This shows saturation, not a uniquely identified bottleneck.

### V4 consensus batching (dev/v4-consensus-batching, preliminary)

Three replicas, transport group 32, 32 clients, up to 1,024 in flight, single core per replica. Batch sizes 1 and 4 have five trials; size 8 has only two reported trials. No results for 16 or 32 were supplied.

| Consensus batch | Trials | Median ops/s | p50 ms | p99 ms | Mean occupancy | Sampled empty % | Sampled local fast % |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 1830.40 | 550.871 | 626.118 | 1.00 | 0.01 | 100.00 |
| 4 | 5 | 3616.00 | 277.896 | 356.235 | 4.00 | 0.02 | 100.00 |
| 8 | 2 | 4153.60 | 241.140 | 317.537 | 8.00 | 0.04 | 100.00 |

All reported trials succeeded with zero errors and reported outbound drops. Batch 4 achieved approximately 1.98x and preliminary batch 8 approximately 2.27x the same-binary singleton throughput. Full batches and first-phase local decisions dominate these runs; this is not evidence about adversarial slow-path performance. Fixed-capacity inline command storage makes V4 singleton cost different from the earlier V3 code. Compare within a branch first.

### V4 parallel-runtime results

Not yet measured on CloudLab. Use the script above, including a one-core control and the four-core configuration, before attributing gains to concurrency. The current verified sequential application cache still scans its history; group response buffering and single-slot consensus remain. These limitations and the remaining formal composition proof are distinct from the benchmark observations.
