# Rabia-RS — stateless client submissions

Research implementation of Rabia's value-carrying Weak-MVC and in-memory state-machine replication. The original SOSP 2021 Rabia paper and [2024 errata](https://cs.nyu.edu/~apanda/classes/sp26/papers/rabia-errata.pdf) are the protocol references. V7 builds on V6 indexed application and parallel peer I/O. It retains out-of-window decisions and installs them in order as gaps close. Earlier branches remain available as baselines. **End-to-end verification and independent review remain open.**

For a distributed run, follow the [CloudLab guide](docs/cloudlab.md). After collection, `python3 experiments/run.py` prints client and recovery metrics, packages the results in a `.tar.gz` archive, and prints its SHA-256 digest and an `scp` command to run on your local machine.

V8 raised the consensus batch cap to 64 and used peer protocol RB06. The [batching comparison](docs/cloudlab.md#compare-consensus-batches-of-32-and-64) pairs batches of 32 and 64 at each supported test lane count on the same build.


**Integrated experimental qualification (2026-12-17):** this branch combines
verified non-origin Range/DeleteRange descriptor reuse and DeleteRange staging,
inline incremental origin consumption, opt-in split/coalesce routing, and
opt-in independent control/data/recovery peer transports. See
[V16b.4 — integrated pipeline candidate](#v16b4--integrated-pipeline-candidate-2026-12-17)
for exact changes, proof scope, evidence, tradeoffs, flags and remaining gates.
The canonical TCP fixture remains private/test-only; no production etcd v3 API
or end-to-end verification claim is made. Default behavior is unchanged.

## V16b — ordered application candidate

**Experimental serving branch:** `dev/v16b-point-bench` adds an opt-in
point-only compatibility adapter that runs this ordered kernel on the
actual application thread. The original V16b checkpoint and default
serving mode still use the V15 backend. See
[V16b experimental point-serving integration](#v16b-experimental-point-serving-integration-separate-benchmark-branch)
for the exact scope and reproduction instructions. Historical sections
below describe the original candidate before that experimental switch.

Development branch `dev/v16b-ordered-application` starts at
`0fcd74a996b5c17ba065726962107b62df18eb42`. V16a already supplied the
abstract keyspace and revision contracts and the independent etcd oracle.
Finishing transaction, request-retirement, and reply-refinement work in V16a
would delay feedback on the ordered index. Those obligations apply when the
corresponding features enter scope. The production switch depends on a separate
obligation that V16b exposes directly: refinement of the actual byte index and
seeked traversal to the abstract keyspace. The TCP service continues to use its
existing application store. This increment is a runnable storage candidate for
the formally verified, high-throughput, leaderless etcd v3 target.

### What changed

- `src/v16_application.rs` implements a sequential owner for normalized
  current-revision Range, Put, and DeleteRange. `src/lib.rs` exports the
  experimental module. One `BTreeMap<Arc<[u8]>, Stored>` uses owned byte
  keys and shares immutable values through the existing `SharedPayload`.
  `Arc` ownership is independent of key identity. Point queries borrow the
  caller's bytes and seek by content. Intervals are ascending unsigned-byte
  ranges with an inclusive start and exclusive or unbounded end. Equal or
  reversed bounds return empty results. Prefix normalization increments the
  last byte below `0xff` and drops its suffix. An all-`0xff` prefix is
  unbounded above. Empty starts are rejected and a one-byte zero key is valid.
- Range reports the full count even under a positive response limit. `limit=0`
  is unlimited, negative limits are rejected, `keys_only` preserves metadata,
  and `count_only` returns the count with no entries and `more=false`.
  Put always advances the revision once, including an identical write.
  A nonempty DeleteRange advances it once for the whole deletion, leaves
  unrelated keys in place, and emits before-images in key order with
  zero-based ordinals. Empty deletes and reads keep the current revision.
  Put and DeleteRange optionally return previous entries. Changes contain
  full before/after images for future MVCC consumers.
- `Limits` are fixed for the life of each candidate instance. A future
  replicated caller must configure the same limits everywhere. The four
  inclusive caps cover matched scan entries, deleted entries, response
  entry bytes, and change-image bytes. The Rust oracle fixture uses 4,096
  scan entries, 1,024 deleted entries, and 4 MiB for each byte budget.
  The kernel has no default limits. Each emitted image charges key bytes,
  projected value bytes, and 24 bytes for three 64-bit metadata fields.
  Before- and after-images both charge the change budget. A previous entry
  can charge both independent budgets. These are logical byte counts.
  Allocator overhead, vector capacity, shared backing storage, change
  envelope fields, and protobuf framing are outside those counts.
- DeleteRange checks all limits and the next revision before the first
  removal. A too-large read returns an explicit error, and a rejected
  mutation leaves the map and revision intact. Scan-limit rejection can
  inspect one excess match. The store does not use local load or time to
  select an outcome. Allocator failure is a process-level failure.
- `src/v16_limits.rs` contains the exact checked arithmetic called by the
  candidate. The existing mutation runner adds four proof controls for
  missing metadata, an exclusive budget boundary, negative counters, and
  a missing counter increment. The Rust and formal workflows build the
  differential candidate and check these helpers with the pinned Verus.
  `examples/v16b_oracle.rs` is a test driver for `checks/v16_etcd_oracle.py`.
  The driver compares Rust replies and changes with the existing model.
  The official etcd JSON gateway independently checks those replies.

### Verification

Local runs used Rust `1.99.1` (`58cf8f9c3`), Verus
`0.2026.10.18.7d82994`, Z3 `4.13.3.0`, and the locked etcd `3.6.15`
Linux executable (`a334642`). The archive and executable matched the
digests in `reference/v16-etcd.sha256`.

| Check | Result |
|---|---|
| `cargo test --locked --all-targets` in debug and with `--release` | 99 passed in each run. The ignored index-growth case passed separately in release. |
| `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings` | Both passed. |
| TCP, binary, persistent, pipeline, recovery, admission and multilane process checks | Passed. |
| `python3 -m unittest discover -s tests/python -v` | 68 passed. |
| Existing `checks/run_smt.sh` before and after the change | 15/15 parametric and 11/11 history outcomes matched in each run. |
| Pinned Verus `--no-cheating` | All existing Verus entry points passed, including the abstract V16a model. The new executable helpers verified 2/2. |
| `python3 checks/check_verus_mutations.py` | 66/66 rejected with proof errors. Each new control produced 1 verified and 1 error. |
| Live etcd oracle with the Rust candidate enabled | 28/28 etcd cases and 27/27 Rust cases matched. The one extra etcd case covers Txn validation, outside the Rust subset. |

```bash
cargo build --locked --example v16b_oracle
python3 checks/v16_etcd_oracle.py --etcd /path/to/verified/etcd \
  --sha256 "$VERIFIED_EXECUTABLE_SHA256" \
  --candidate target/debug/examples/v16b_oracle --out evidence/v16b-oracle
verus --no-cheating --crate-type=lib src/v16_limits.rs
VERUS_BIN=verus python3 checks/check_verus_mutations.py
```

Rust tests also cover distinct allocations containing the same key,
prefix edges, exact cap hits, cap rejection after partial preflight,
revision/version overflow, delete order, and recreation. The live
comparison is finite evidence against the pinned single-node etcd
gateway. The original Coq reproduction was not rerun locally. The
parent checkpoint has [green Rust CI](https://github.com/ltseng3/rabia-rs/actions/runs/49850951804)
and [green formal CI](https://github.com/ltseng3/rabia-rs/actions/runs/49850951926).

| Isolated checkpoint source | SHA-256 |
|---|---|
| `src/v16_application.rs` | `855ad22185b5acbd464c1d717ba45ec4aeffc66848947da5a57e27b538ad59d0` |
| `src/v16_limits.rs` | `1d51df65680dd3223f455b0363a0400d58700a18aa2a2d31489482ca4aa3feb5` |
| `examples/v16b_oracle.rs` | `645d23ac7e10bfbb9284c010207749f529cedb54527a7c13ec76abb17a5f4aad` |
| `checks/v16_etcd_oracle.py` | `223634d221655f84d19a421e9fb62c32dbc2b3d40d8c1cea9342a4922ad3462f` |

### Tradeoffs and performance

For `n` live keys and `k` matches, exact lookup takes one logarithmic tree
seek. Range costs `O(log n + k)` tree and iteration work. Requesting one
result still scans the matching interval to compute its exact count.
Count-only keeps no result vector. Put seeks the old value and inserts the
new image, with two tree descents and shared-pointer traffic. New keys copy
their bytes once so the index can own them independently of command bodies.
Ranges and changes share keys and values, so held outputs can extend the
lifetime of those allocations. DeleteRange stages handles through a single
seek and scan, then pays `O(k log n)` for removals. It allocates bounded
output vectors and avoids copying the entire map. Long common byte prefixes
increase comparison cost. Range counting, delete preflight, and output
ownership all add work on a future single apply owner, where a broad operation
can delay the operations behind it. The limits bound per-operation logical
work. They leave total live memory and output retention to a later resource
policy.

A local release microbenchmark repeatedly read near the end of a warm
in-memory map with four-byte keys and a shared 64-byte value. Seven samples
of 100,000 calls followed a warmup in each case. Median ns per call follow.

| Operation | 1,024 live keys | 131,072 live keys |
|---|---:|---:|
| Exact key | 118 | 187 |
| One matching key, limit 1 | 139 | 221 |
| 256 matching keys, limit 1 | 1,079 | 1,194 |
| 256 matching keys, count only | 917 | 994 |

These timings cover candidate execution on one local process with hot keys.
CPU topology was unavailable in the sandbox.
Serving-path throughput, tail latency, mixed traffic, and large or
common-prefix keys require separate measurements.

### CloudLab comparison

Run on the APT5 controller with the same three replicas, two client nodes,
and closed-loop settings as the V15 quick comparison. The command first
runs the release kernel tests and timing example on the controller. It
then compares the V15b.6 serving baseline and the V16b branch on CloudLab.
Both network arms run the existing application store, so their results
measure serving-path regression. The kernel CSV measures V16b directly.

```bash
(
  set -euo pipefail
  cd "$HOME/rabia-rs"
  git fetch origin refs/heads/dev/v16b-ordered-application
  candidate=$(git rev-parse FETCH_HEAD)
  git show "$candidate:experiments/compare_v16b.py" |
    REPS=3 python3 -u - --candidate "$candidate"
)
```

Set `DRY_RUN=1` on the Python invocation to inspect plans without SSH or
building. Add `--kernel-only` to run just the local kernel checks, or add
`--etcd /path/to/verified/etcd` to include the live differential check.
The controller needs Rust 1.99.1 for kernel runs. `WITH_V15_HISTORY=1` adds
the V15a and V15b.4 arms, and `WITH_V14=1` adds V14. Use `--topology` if your
CloudLab reservation has a different node mapping. A completed run writes a
bundle, SHA-256, and (for a network sweep) an `scp` command under
`results/v16b-quick-*`. The bundle preserves the revision list, topology,
kernel output, and per-arm summaries and logs.

#### CloudLab results for the isolated checkpoint

The supplied stdout records the APT5 controller run `v16b-quick-l0yvbfov`
against V15b.6 `b0b058dc8ae3227ba235836b41edb1a4f4905053` and V16b
`8832c4920ca429d1072e858c02451e2c2cbefa07`. Each arm ran three sequential
10-second closed-loop trials with three replicas, two client hosts,
16 lanes, four consensus workers, 128 operations per consensus batch,
64 per transport group, 250 clients, a 500 µs batch wait, and 1 s recovery.
The workload used the scalar TCP protocol and the existing serving store
in both arms. The trial percentiles pool clients within each trial.

| Arm | Trial | Ops/s | p50 ms | p95 ms | p99 ms | Late | Rejected |
|---|---:|---:|---:|---:|---:|---:|---:|
| V15b.6 | 1 | 2,234,025.20 | 4.60 | 10.08 | 101.64 | 15,652 | 0 |
| V15b.6 | 2 | 2,203,779.20 | 4.62 | 8.17 | 96.23 | 15,776 | 0 |
| V15b.6 | 3 | 2,221,495.70 | 4.67 | 9.20 | 87.55 | 15,635 | 0 |
| V16b | 1 | 2,241,106.90 | 4.75 | 14.72 | 71.30 | 15,811 | 0 |
| V16b | 2 | 2,253,197.30 | 4.75 | 7.66 | 100.93 | 15,675 | 0 |
| V16b | 3 | 2,206,352.40 | 4.66 | 14.01 | 67.94 | 15,836 | 0 |

All six trials passed. Means were 2,219,766.70 and 2,233,552.20 ops/s
(+0.62%). Mean trial p95 rose from 9.15 to 12.13 ms (+32.6%) and mean
trial p99 fell from 95.14 to 80.06 ms (−15.9%). Late counts were 47,063
and 47,322. Peak sampled peer queue bytes reached the 64 MiB cap on
both arms. Cumulative per-trial byte drops ranged from 40,754 to 49,495
on V15b.6 and from 9,891 to 130,738 on V16b. The variation and the small,
sequential sample leave the latency movement unexplained. These runs
establish the prior serving baseline and supply no network measurement
of the ordered store.

The controller passed the four isolated Rust kernel tests. Kernel timing
uses the warm, repeated reads described above, in median ns per call.

| Operation | 1,024 live keys | 131,072 live keys |
|---|---:|---:|
| Exact key | 198.1 | 337.8 |
| One matching key, limit 1 | 238.2 | 383.7 |
| 256 matching keys, limit 1 | 1,956.5 | 2,065.2 |
| 256 matching keys, count only | 1,891.1 | 2,000.1 |

The supplied stdout has SHA-256
`fe7874e9d3a9ee35b43bbfab953a64bf4e46d7fb8d029793ee4845d5947cee9d`.
It reports `bundle.tar.gz` SHA-256
`57de084e495e3b76e06a1c7bf43f176dd03b0036208b222a74c7ee7abb055dd3`.
The archive bytes were not available for independent inspection.

#### Ordered-apply integration

`src/application_order.rs` extracts the serving owner's contiguous slot
cursor and batch-ID replay set. `src/runtime.rs` uses that shared code,
keeps dispatch to the existing store, and still publishes progress after
execution and sends results only to the originating peer and incarnation.
`src/application_slot.rs` contains the executable slot checks used by both
paths. These checks require the next contiguous slot below the existing
global limit and a batch identity exactly when the decision carries
operations. Slot errors precede batch-kind errors.

`OrderedApplication` in `src/v16_application.rs` uses the same gate for
already ordered, normalized V16b operations. It consumes empty and
replayed slots without executing operations. For a new batch it returns
one position-aligned result per operation, including application errors,
and includes the batch identity for reply routing. It takes a complete
borrowed slice and rejects batches above the existing 128-operation cap
before advancing the cursor. A rejected operation within an accepted
batch preserves the keyspace and still occupies its reply position.
Later operations in that batch execute in order. Batch identity includes
the proxy, process incarnation, and sequence. As in the serving path,
the ordering layer must establish immutable content under that identity.
Replay suppression uses the identity and relies on the orderer's existing
conflicting-command checks. Per-operation accounting applies to each
retained result. An aggregate live-reply byte policy is still required
before serving these results over TCP.

`examples/v16b_oracle.rs` now runs each normalized differential operation
through the ordered entry in its own installed slot. The new mixed-batch
tests cover empty and replayed slots, different incarnations, gaps,
wrong batch kinds, the batch size cap, and a rejected DeleteRange followed
by a read in the same batch. The shared gate retains one identity per
accepted nonempty batch under the existing slot bound and uses one set
insertion on first application. The original CloudLab run predates this
refactor, so its measurements provide the baseline for a future rerun.

Local integration verification used the same pinned Rust, Verus, and etcd
versions listed above. `cargo test --locked --all-targets` passed 101
tests in debug and with `--release`. The separate ignored index-growth
test, rustfmt, Clippy with warnings denied, and the TCP, binary,
persistent, pipeline, recovery, and admission smoke checks passed.
The Python test suite passed 68 tests. `checks/run_smt.sh` matched all 15
parametric and 11 history outcomes before and after the change. The
ordered oracle matched 28 etcd cases and all 27 applicable Rust cases.

Pinned `verus --no-cheating --crate-type=lib src/application_slot.rs`
reported 3 verified and 0 errors. The proof covers acceptance, exact
cursor arithmetic, the exclusive slot limit, and error priority. All 70
Verus mutation controls were rejected by `checks/check_verus_mutations.py`.
Each of the four new controls produced 2 verified and 1 proof error for
admitting a gap, admitting the slot cap, ignoring batch kind, or advancing
twice. The accounting helpers, abstract V16a model, and existing binary
store also passed their pinned Verus checks. Executable replay tracking
and reply composition are exercised by Rust tests. The pinned index
probe again rejected stable `BTreeMap::range` before proof checking.

| Integration source | SHA-256 |
|---|---|
| `src/application_order.rs` | `6b1d29c4db95a41e36b46c6b2cfc54e18eaafcc0f7c41a195e497b6b02825978` |
| `src/application_slot.rs` | `28fe9312fa52709b2ca068ade7e33d4511d216c8f3291574525c9b31ef07c4a0` |
| `src/v16_application.rs` | `88ec2250b2ade07409f8a1e6d3e5416a2f1f9b329444b952e20fa6166b7a9aea` |
| `src/runtime.rs` | `92aa56faf080d49e44a6167fd3a7f3a68a3244b0fcd155f290b2ba7e61604107` |
| `examples/v16b_oracle.rs` | `a08d8197787e8741c058d6d83c5794e62037f5442769b024f0fe6d6233a8525a` |

### Conditional stable-index refinement

The application now uses the private `src/v16_index.rs` adapter for its
one stable `BTreeMap<Arc<[u8]>, Stored>`. The ghost map is keyed by byte
contents. Borrowed queries and interval endpoints use `[u8]`. The empty-map
constructor uses the pinned library's existing proof. Key borrowing,
sharing, unsigned lexicographic bound checks, and the empty reversed-range
case are proved. `src/v16_prefix.rs` proves that incrementing the rightmost
byte below `0xff` and truncating the suffix selects exactly the prefix
matches. An all-`0xff` prefix uses an unbounded upper end.

| Trusted standard-library boundary | Contract used by the application |
|---|---|
| `own_key` | `Arc::from` preserves the input slice's bytes. |
| `get` | Borrowed lookup returns the stored pair for exactly that byte sequence, or reports absence. |
| `insert` and `remove` | Update or remove exactly the content key. All other logical entries are preserved. |
| `range` | The ordered ghost sequence contains exactly the matching entries and their map values. A bounded seek requires a strictly increasing half-open interval. |
| `ByteRange` view and `next` | The opaque standard iterator has a remaining sequence. Each successful call consumes its head. Exhaustion leaves the empty remainder. |

`spec/v16_application_entry.rs` verifies the same executable kernel that
Cargo builds. The proof covers prefix normalization, the match sequence,
Range order, values, projection, counts and continuation flags, Put's
revision and metadata transition, complete ordered deletion and
before-images, and unchanged keyspace and revision on returned errors.
It also checks Put's error priority and grounds scan, delete, and
byte-budget errors in the declared limits. Since Range and DeleteRange
can encounter multiple applicable limits, the proof's error witnesses
are not a complete specification of the priority between those limits.
The new-batch executor proves ordered composition of the same per-operation
dispatcher with one returned position for each operation. The outer
ordered slot and replay integration retains its separate tests and prior
slot-admission proof. This is application refinement conditional on the
listed standard-library contract.

The pinned verifier rejects these standard-library declarations under
`--no-cheating`. `checks/check_v16_application_proof.py` checks the exact
reviewed adapter SHA-256, requires the pinned verifier to report just the
seven expected diagnostics in its `--no-cheating` run, and then runs the
application proof with the declared boundary enabled. Six diagnostics
cover the forwarding functions and one covers the remaining-iterator
view. The opaque iterator representation is part of the same boundary.
The existing proof targets retain `--no-cheating`. The V16 mutation
controls change executable code outside the six trusted bodies.

Local verification used Rust `1.99.1`, Verus `0.2026.10.18.7d82994`, and
the existing etcd `3.6.15` executable digest. The application proof
reported 65 verified and 0 errors after the trust audit. All 80 mutations
were rejected with proof errors. The ten new controls cover byte
comparison, prefix construction, spurious Put rejection, incorrect Put
metadata, an ignored Range upper bound, an incorrect continuation flag, incomplete deletion,
mutating on a rejected delete, and re-executing the first command in a
batch. The stable Rust tests passed 107 cases in each of debug and release,
plus the separate ignored index-growth case. Formatting, strict Clippy,
68 Python tests, the TCP, binary, persistent, pipeline, recovery, and
admission smoke checks, and the before/after SMT outcomes passed. Against
the pinned etcd executable, 28 gateway cases and all 27 applicable Rust
candidate cases matched. The original Coq reproduction was not rerun for
this increment.

```bash
VERUS_BIN=/path/to/pinned/verus python3 checks/check_v16_application_proof.py
VERUS_BIN=/path/to/pinned/verus python3 checks/check_verus_mutations.py
cargo test --locked --all-targets
cargo test --locked --all-targets --release
```

| Proof or ownership source | SHA-256 |
|---|---|
| `src/v16_application.rs` | `da207c3e79bd120c79ace42c8a87af39823e0a6b230809144f71fbeba8646358` |
| `src/v16_index.rs` | `6bdb90261403fa90d2037db0feadc9d577fae9a66851bf2eeaebd1fb67b7acd4` |
| `src/v16_prefix.rs` | `345a09109bdc06ea6efc70591f529b3fb77852a401b43a012aa38101d4ad3c7c` |
| `src/v16_reply_budget.rs` | `079063508477ae82f6d70fb5b2982a127c06210708e22e0e2fc42648f249bf8e` |

### Candidate reply ownership and serving gate

`src/v16_reply_budget.rs` reserves checked aggregate credits before an
origin group is admitted. It charges worst-case logical reply and change
bytes, fixed charges for the emitted records, and a declared transport
buffer budget. The single-use reservation checks the admitted group size
and policy before installing its decision. Logical and encoded reply
owners carry the credit across handoff, cancellation, and writer lifetime.
Encoding receives a fixed mutable slice and can expose only a checked
prefix. A too-large length or encoder error returns the same applied
result and credit for retry or cancellation. Local reservation refusal
does not enter replicated execution as an operation error.

This accounting bounds the declared charges and fixed encoded buffer
lengths. Shared backing ownership, spare vector capacity, allocator and
queue overhead, and scratch allocations need separate accounting before
the TCP queue can use it as a memory bound. A conservative worst-case
reservation may reduce concurrent admission for small requests. Encoding
allocates and zeroes the declared buffer, whose capacity stays charged
through the writer. The stable index still seeks through the tree. The
proved bytewise endpoint check may cost more on long common prefixes than
the previous slice comparison. The CloudLab sweep above predates this
proof and reply checkpoint.

The local release microbenchmark (`cargo run --locked --release --example
v16b_timing`) measured 174.0 ns for a near-tail exact read and 787.7 ns
for a 256-match range returning one entry at 131,072 live keys. It uses
hot keys in a single process and measures the kernel alone. Throughput
and tail latency with V16b enabled require a distributed measurement.

The TCP service continues to dispatch to the existing store. Serving the
candidate requires an agreed versioned wire format and limit policy,
credit transfer through the live ingress, apply, and reply queues, and a
homogeneous distributed test run with the candidate enabled. Transactions,
history, watches, durability, and the native etcd v3 adapter are separate
milestones.

### Serving integration preparation after `c36f8ac`

`application_step` and the per-operation handlers share the success predicates
for Range, Put, and DeleteRange. The ordered batch trace now exposes response
revision, values, metadata, previous values, ordered change sets, and the
applicable response, scan, deletion, and change limits. Dispatcher mutations
corrupt responses after the individual operation succeeds. They check that the
common relation detects corruption even when the keyspace transition is correct.

Put verifies the exact error order. The Range and DeleteRange proof relations
give witnesses for allowable errors. The executable uses a fixed order when
limits overlap. Range validates its start, then its limit, then checks the scan
cap before considering the next returned entry's byte charge. DeleteRange
validates its start, then checks the scan cap, delete cap, change bytes and
optional previous-value response bytes at each matching key, in that order.
Revision exhaustion is checked after successful DeleteRange preflight for a
nonempty deletion. Every returned error preserves the map and revision.

The same ordered installer that Cargo invokes now verifies advancement,
empty slots, replay suppression, and position-aligned results for new batches.
It rejects exactly oversize inputs, noncontiguous or out-of-bounds slots, and
slot kinds inconsistent with the batch identity and operation count.
Replay indexing still uses one ordered set. It uses a scalar tuple whose
components preserve sequence, proxy and both incarnation fields. The key is
proved injective and uses the pinned standard library's scalar tuple ordering
contracts. `OrderedApplication::install` forwards the slot and existing batch
limit to the proved method. It still receives the ordering layer's validated
association between batch identity and immutable operations. The proof does
not establish this association from raw network messages. The live reply
owner uses a verified equal-length positional zip after looking up the batch.
Channel routing, client receipt, and distributed trace refinement remain
separate obligations. A consensus batch is a sequence of operations.

The trust audit pins the exact adapter source and pinned toolchain, checks
the actual proof module graph and Cargo routes, and inventories the code
outside Verus. It rejects new proof bypasses, conditional code inside checked
items, and changed executable exclusions. The diagnostic challenge from
`--no-cheating` still expects the exact seven reviewed diagnostics. The
existing proof targets retain `--no-cheating`. The byte-index adapter uses
a content view without inferring structural equality for heap-backed keys
whose comparison returns `Equal`. This avoids the generic equality issue
documented in [Verus #3029](https://github.com/verus-lang/verus/issues/3029)
and fixed upstream in [#3365](https://github.com/verus-lang/verus/pull/3365).

`src/v16_wire.rs` adds experimental version 1 canonical immutable command
bodies and bounded per-operation reply frames. Command bodies begin with
`V16`, a version byte, and an operation count. The codec validates tags,
flags, lengths, counts, signed limits, and trailing bytes. Prefixes normalize
to explicit exact, half-open or unbounded spans before encoding. Framed replies
include revisions and key metadata, distinguish missing values from present
empty bytes, and use closed operation error codes. The wire-derived reply
maximum includes framing and per-entry overhead. A decoded Put currently
owns a separate copy of its value. Exact consensus identity association and
live payload-pool accounting for those allocations are still required.

`src/v16_policy.rs` validates an explicit deterministic application and
command policy and produces canonical peer descriptor bytes covering every
limit and both versions. The descriptor has no local memory-budget fields.
No production limits were selected in this increment. `src/v16_reply_budget.rs`
can reserve a client group's replies once using the wire-derived frame bound.
Each position carries a share of that credit and can bind to its eventual
`(BatchId, offset)`, including across a split or coalesced group. A mismatch
returns both owners. A successful encode carries the credit through writer
ownership. These APIs need to be attached to the real router registrations
and queues before claiming a distributed memory bound.

The existing TCP backend remains active. This checkpoint supplies the
ordered proof, codec, policy descriptor, and positional ownership pieces.
Live peer negotiation, canonical payload admission and catch-up, full backing
allocation accounting across the real queues, and an activated distributed
test run are still acceptance requirements. The existing CloudLab results
remain the V15b.6 and old-serving-path baseline. No new CloudLab figures are
claimed here.

An exact Range count can require visiting an interval even when only one
entry is returned. A scan cap can turn an otherwise valid large etcd Range
into an explicit resource error, including during Kubernetes-style prefix
pagination. The reserved group stays charged until its last position drops,
so a slow writer can limit admission even after the other replies have been
released. The encoder allocates and initializes the full per-operation frame
bound. Retained Put copies, transient change records on non-origin replicas,
and sequential apply time for wide scans are also measurement targets once
the backend is serving.

Local verification used Rust `1.99.1`, Verus `0.2026.10.18.7d82994`, and pinned
etcd `3.6.15`. The application target reported 107 verified and zero errors,
and the standalone no-cheating reply-pair target reported one verified and
zero errors. The 12 existing no-cheating Verus targets also passed locally.
All 89 negative proof controls were rejected with actual proof errors.
The nine new controls cover response revision, previous values, change
records, Range value projection, empty-slot classification, rejecting
valid slots, incarnation identity, replay execution, and reply pairing.
The locked debug and release suites passed 113 tests each,
plus the separate request-index growth test. Formatting, strict Clippy,
76 Python tests, the TCP, binary, persistent, pipeline, recovery and
admission smoke checks, and 15 parametric and 11 history SMT outcomes
before and after the change passed. These TCP checks exercised the existing
backend. The two independent reviews covered the proof audit and the
dispatcher, replay, codec and oracle behavior. The application install
contract incorporates the review finding on spurious rejection and the
global slot bound.

```bash
export VERUS_BIN=/path/to/pinned/verus
python3 checks/check_v16_application_proof.py
"$VERUS_BIN" --no-cheating --crate-type=lib src/application_reply.rs
python3 checks/check_verus_mutations.py
bash checks/run_smt.sh
cargo fmt --all -- --check
cargo test --locked
cargo test --locked --release
cargo test --locked --release --test kv request_index_across_observed_growth_points -- --ignored --nocapture
cargo clippy --locked --all-targets -- -D warnings
python3 -m unittest discover -s tests/python
cargo build --locked --bins --example v16b_oracle
for check in tcp binary persistent pipeline recovery admission; do
    python3 "checks/${check}_smoke.py"
done
ETCD=/path/to/verified/etcd
python3 checks/v16_etcd_oracle.py --etcd "$ETCD" \
    --sha256 "$(awk '$2 == "etcd" {print $1}' reference/v16-etcd.sha256)" \
    --candidate target/debug/examples/v16b_oracle --candidate-wire \
    --random-steps 512 --seed 20261216 --policy-cases --out evidence/v16-oracle/run
```

The expanded oracle matched 541/541 etcd cases, 540/540 applicable Rust
cases through the ordered installer and codec, and 24 additional Rust
policy cases. The local `oracle.json` for seed `20261216` has SHA-256
`5bb2ff73f5826b0a200e7c7a91e8dda0c85b97f5e86b36e8f69eaef321223de3`.
The [Rust workflow](https://github.com/ltseng3/rabia-rs/actions/workflows/rust.yml?query=branch%3Adev%2Fv16b-ordered-application)
stores its oracle input, outputs and source digests in `v16-etcd-oracle`.
The [formal workflow](https://github.com/ltseng3/rabia-rs/actions/workflows/proofs.yml?query=branch%3Adev%2Fv16b-ordered-application)
records the full SMT, Verus, mutation and Coq evidence by revision.

| Source | SHA-256 |
|---|---|
| `src/v16_application.rs` | `8c3e34396bf538301b12ea1533774e19d414d6f857dc73f5d237fdab2003b43d` |
| `src/v16_index.rs` | `6bdb90261403fa90d2037db0feadc9d577fae9a66851bf2eeaebd1fb67b7acd4` |
| `src/application_order.rs` | `ad588c80354403f6181af80edaba2a78575b63984a448c64ec4640b1e5f7bf47` |
| `src/batch_id.rs` | `dac0570beeb95ce8e98586d8d05124bed74127d19fa5f7a30e6282f56d7b9c4b` |
| `src/application_reply.rs` | `bfedfbe74708bd839ab95a4ee5af1b07c6856b171610ec1a7025240156bf5cb9` |
| `src/v16_wire.rs` | `191b8e2f7b619601987ce151d1d9f704a8ebe9e95a63d41a286a2102aaabad21` |
| `src/v16_policy.rs` | `23e9e6c6df6e4e8fdebb76611d31f608687e6cf8afae02129082898bb7fffe30` |
| `src/v16_reply_budget.rs` | `8fbbc0c6f5f637368a0973e99aabc875196c3e06b3b10188d779f060e4070c5a` |

## V16a.2 — isolated cursor feasibility investigation (not a production change)

Owner selected Approach B for exploration. Branch `dev/v16a.2-cursor-spike`
starts from V16a `f6dad68dcc7a883f2fa53394cc5b8095ae8e6338`. No toolchain, Cargo lock, runtime, original
proof or reference source changes. The experimental source lives in
`experiments/cursor-spike/`, outside the production Cargo targets.
`control.rs` adapts the upstream Verus primitive cursor test (Verus
7d82994, source/rust_verify_test/tests/btree.rs). `range.rs` attempts an
arbitrary primitive-key half-open traversal proof (soundness, completeness,
ascending order and map frame). `bytes.rs` tests the actual nightly
byte-key cursor against independent full-map filtering; this is not a
verified byte index. A candidate nightly 2026-10-18 is used only inside the
isolated script; production remains Rust 1.99.1. The same primitive sources
are tested with the original Cargo manifest and lock in scratch crates.
No RUSTC_BOOTSTRAP workaround or new trusted specification. The script
preserves individual exit codes; a successful workflow orchestration is
not proof acceptance. First actual run at `12f75fd73a50216ca0422aeaeb2e1db0c08bfd67`:
[CI 49849636690](https://github.com/ltseng3/rabia-rs/actions/runs/49849636690).
Nightly 2026-10-18 (rustc 1.101.0-nightly, 8006091eb) installed; byte-key
functional tests and both exact-source scratch Cargo tests passed.
Pinned Verus rejected control, range and control --compile with E0658
before proof checking. The probe's cfg_attr had hidden the feature in
ghost mode; try an explicit unconditional feature declaration in these
isolated files, not a production toolchain change. First-run raw evidence:
[artifact 17024580587](https://github.com/ltseng3/rabia-rs/actions/runs/49849636690/artifacts/17024580587)
(SHA-256 `4948ed6bf79c2c3209a4e2bef81f0e1edd3cd6b342aa46bbdaccc85643a0eddc`).
Do not count feature errors as proof results.

Second run at `297cb169a2dd9adfdc9a236f30c6ee0e45820290`:
[CI 49850001240](https://github.com/ltseng3/rabia-rs/actions/runs/49850001240).
With the unconditional feature flag, pinned Verus control and control
--compile both passed (1 verified / 0 errors). The arbitrary u64 bounded
scan reached actual proof checking but failed map-frame, completeness,
and loop-break invariant obligations (0 verified / 2 errors; 3 diagnostics).
All nightly execution tests passed again. Raw evidence:
[artifact 17024437873](https://github.com/ltseng3/rabia-rs/actions/runs/49850001240/artifacts/17024437873),
SHA-256 `5e7a6e4d511571c00c2e51455c5446d8df22e2d06d5777bee1e1693db5fc63be`.
The next probe preserves the exact executable scan and strengthens loop
proof annotations: keep the after-borrow relation, specify exit completeness
and order, and distinguish the number of consumed entries from the number
emitted at an upper-bound break. An exclusive-upper-bound mutation is
attempted only if the positive scan proves. The pinned verifier and nightly
have different compiler/standard-library source revisions; source-level
build success alone does not establish that the same std implementation
was used.

Third run at `8c309ca1f827acb2afae17c3d7025ae2ce1db407`:
[CI 49850557533](https://github.com/ltseng3/rabia-rs/actions/runs/49850557533).
The range prototype hit a parser error (invariant_except_break must come
before invariant, per the upstream loop tests); ordinary nightly range
build also failed at the macro parser. Control, control --compile and byte
execution still passed. This is not a proof rejection. Correct the clause
order without changing the algorithm. Raw evidence
[artifact 17023394463](https://github.com/ltseng3/rabia-rs/actions/runs/49850557533/artifacts/17023394463)
(SHA-256 `40b5c8568f96ca16a168c6f311577abf4b777056a3d26d4500640483dd96dbc6`).
Byte ordering
laws, byte-key refinement, real negative proof controls and independent
review remain required before a V16b representation decision.

## V16a — application semantics and oracle (partial candidate)

Frozen baseline: `b0b058dc8ae3227ba235836b41edb1a4f4905053` on
`dev/v15b.6-binary-replies`; [Rust baseline CI](https://github.com/ltseng3/rabia-rs/actions/runs/49796085795)
and [formal baseline CI](https://github.com/ltseng3/rabia-rs/actions/runs/49796085868).
Development branch: `dev/v16a-application-model`. The long-term goal is a
formally verified high-throughput leaderless etcd v3-compatible service,
eventually exercised by Kubernetes. Rabia orders immutable commands;
the sequential application owner assigns revisions and interprets them.

**Owner decisions.** Reuse Rust's existing ordered map and the pinned Verus
specifications; no custom B/B+ tree or storage engine. Legacy scalar and RC01
backward compatibility is no longer a requirement; retire interfaces only
when replacing them deliberately, not as an incidental change in this
reference-model increment. Historical scalar imbalance and large-value
latency investigation are deferred; correctness and application functionality
take priority. CloudLab access is available to the owner, but no usable SSH
session or raw experiment archive was supplied to this execution environment.

**Actual changes (reference only).** `checks/v16_application_model.py`
defines immutable version-1 normalized request objects, exact/unbounded/half-open
byte spans, Entry metadata, responses and ordered before/after Change records.
It separates applying an installed slot from executing a logical request.
An empty or repeated exact batch advances only the slot watermark; a conflicting
batch ID or skipped slot is an invalid history. Within a new batch responses
are paired by position. The optional stable logical ID is scoped to the
in-memory reference history (client bytes, sequence); exact request equality
replays the original response including its revision; conflicting supported-schema
reuse returns an error without changing state. Unidentified identical requests
are independent. No retirement, durability, network retry guarantee or
production deduplication is implemented. Unknown schema is rejected before
deduplication. Input objects are assumed normalized and well typed; this is
not a wire decoder or a validated public API.

Revision starts at 1 (candidate etcd semantics); Put always increments once,
including identical values; DeleteRange increments once if any keys exist,
otherwise not at all. Create and modification revisions and version follow
the live key lifecycle. Revisions and versions are checked signed-64 counters;
the model also bounds slot progression for testing (not a change to actual
consensus slot types). Reads and duplicate requests preserve keyspace and
revision. Range sorts unsigned byte keys, returns the requested half-open or
unbounded interval, supports limit=0, keys_only, count_only and full count/more
metadata; previous entries are optional. Negative limits are rejected as a
provisional subset restriction, not a claim about etcd. Oversize limits,
historical reads, transactions, leases, and protobuf encoding are not yet
implemented. Model semantics are provisional until differential and formal
evidence; no production error mapping or initial-state rule has changed.

**Reply contract for review.** A reply corresponds to (batch ID, position)
and, when preserved, stable logical ID. An applied success reports the
logical result, not durable persistence or a proven real-time order. A
definite pre-admission rejection means the submission was not admitted;
a timeout/disconnect after possible admission has unknown outcome. Failure
to encode a legacy reply after applying a command must not undo the command
or imply no effect. The model returns logical responses only; actual reply
delivery and invocation/response refinement remain open. No arbitrary
etcd client exactly-once guarantee is implied.

**Differential runner.** `checks/v16_etcd_oracle.py` selects stable etcd
`v3.6.15`. It uses the official JSON gateway mapping of
[`api/etcdserverpb/rpc.proto`](https://github.com/etcd-io/etcd/blob/v3.6.15/api/etcdserverpb/rpc.proto)
(Git blob `983dc01725f43f3ceedab25ae1ff63802ce58ae6`), not a hand-written
binary protobuf codec. It requires an externally verified binary SHA-256,
checks the version, starts a disposable single-node loopback server with
a fresh temporary data directory, and records command, version, digest,
raw response JSON/status, and model expectations in oracle.json plus
server.log. Its 22 planned cases cover current-state reads, empty/absent
values, identical writes, binary boundaries, bounded/unbounded ranges,
count and more, key metadata, delete/recreation, invalid empty key and
duplicate writes in an unselected Txn branch, and a post-error read.
It fails on the first mismatch while retaining evidence. Transaction
execution and positive modifying-branch cases remain open. The gateway
does not replace the future native gRPC adapter tests. The exact Linux x86-64 release archive and executable digests are now
recorded in `reference/v16-etcd.sha256` (the original `reference/sources.lock`
is unchanged). The CI job downloads the official release archive and
SHA256SUMS, validates the official checksum, extracts the executable, checks
both locked digests, and runs the differential comparison. Actual live
result: **22/22 matched**, server version 3.6.15, cluster/storage 3.6.0,
exit 0. Empty-key Put and duplicate-key Txn in the unselected branch returned
HTTP 400 / gRPC code 3 with the upstream error messages. Evidence includes
raw server.log and oracle.json. The first verified artifact is
[oracle run 49837452311](https://github.com/ltseng3/rabia-rs/actions/runs/49837452311),
[artifact 17019570585](https://github.com/ltseng3/rabia-rs/actions/runs/49837452311/artifacts/17019570585)
(zip SHA-256 `65ede2027e8b84dfc386dbcab36d4efe2773f1e61e848a539c1c0ff8f98b7c7f`).

**Local verification actually performed.** On the isolated new files,
`python3 -m unittest discover -s tests/python -v` passed 11/11 tests;
`python3 -m compileall -q checks tests/python` and
`python3 checks/v16_etcd_oracle.py --help` exited 0.
Tests cover eight model cases and three adapter cases, including deliberate
mismatch rejection; they are finite tests, not proofs or etcd results.
Published file blobs match the locally tested content:

| File | SHA-256 |
|---|---|
| checks/v16_application_model.py | 5f6beec0bf929a11c2696f7c29d29a402e21a7290988106342af00b56b41a168 |
| tests/python/test_v16_application_model.py | 3cd2a9403dd991f327b54f6fb79736e424e12ad2d00eb35ec374d09e3883e29e |
| checks/v16_etcd_oracle.py | 0e79b78f8715d55ab5b43c7efccba68858dbbd887f9e23c6cb5b0cd78a141c77 |
| tests/python/test_v16_etcd_oracle.py | 7ab568c807e9bfdf87bf732c5a0cb0a413260c819434120e30508edfb5d81def |

Run the live oracle with the executable from a release archive whose official
checksum and locked archive/executable digests have been verified:

```bash
python3 checks/v16_etcd_oracle.py --etcd /path/to/etcd \
  --sha256 "$VERIFIED_EXECUTABLE_SHA256" --out evidence/v16-etcd-oracle
```

**Tradeoffs and performance.** The reference model intentionally copies a
dictionary and sorts keys, and retains exact request/batch history. It is
O(n log n) for a full sorted scan or copied mutation and unbounded in history
size; it must never be used on the service hot path. The oracle is deliberately
small and single-node, checks application semantics rather than consensus,
and has no throughput significance. No production Rust code, consensus,
payload or response paths, original reference lock, original proofs or
dependency pins changed in this increment. The original 59 proof controls
remain unchanged; three new application controls were appended. Therefore no production
performance change is expected; no new performance measurement is claimed.

**Ordered index investigation (source inspection only).** The pinned
[Verus BTreeMap specs](https://github.com/verus-lang/verus/blob/7d829946231d6413a398f6e4160cdfe951261dad/source/vstd/std_specs/btree.rs)
cover get/insert/remove/iter and mutable lower/upper-bound cursors with
position, map and next-element contracts; no direct range specification
found. The existing model uses concrete Key equality in map updates;
deep-view/borrowed-key lemmas require conditions such as injectivity.
Equal bytes in distinct shared Blob allocations must not become distinct
logical keys. Investigate canonical owned byte keys and verified ordering
laws before committing to an index; owned keys may copy bytes but release
batch ownership earlier, while shared values preserve zero-copy potential.
Check cursor availability in normal pinned Rust as well as Verus.
If no efficient proven bounded scan is available, return the library gap
and alternatives for review rather than implementing a custom tree or
adding an unjustified assumption. Stdlib contracts remain in the TCB.
`checks/run_v16_index_probe.sh` now generates and runs isolated pinned-Rust
functional tests (equal content in distinct allocations, exact interval and
prefix boundary scans) and an independently verified primitive comparison
control. It records separate stable-cursor, Vec<u8> ordering-law and direct
Range verification attempts with complete exit status/logs. The exploratory
probes are deliberately non-gating, while functional and primitive controls
must pass. The [probe CI](https://github.com/ltseng3/rabia-rs/actions/runs/49838947468)
step and full formal workflow passed at commit
`dfe56696e55886bcbf95198931ec4a95517d702d`. Downloaded and inspected
[probe artifact 17019089054](https://github.com/ltseng3/rabia-rs/actions/runs/49838947468/artifacts/17019089054)
(zip SHA-256 `7006a073259003d44b3092bdaf771b7c2db69cf9e7bea072c096045b08cca8ca`).
Probe script SHA-256 `df8ddf8ca413ac6898bbf7644ec225cd2ad306ab600cd9e2d5c44b4ff5cc2294`.
Results on actual Rust 1.99.1 / Verus 0.2026.10.18.7d82994:

| Probe | Actual result |
|---|---|
| Standard Rust BTreeMap byte-key functionality | 2/2 tests passed; distinct-allocation equal-key overwrite and exact ordered intervals/prefixes |
| Primitive u64 comparison law control | Verus 1 verified, 0 errors |
| Stable lower_bound_mut / cursor.next | exit 1; rustc E0658, unstable btree_cursors |
| Verus Vec<u8> ordering law | exit 1; 0 verified / 1 proof error, obeys_cmp postcondition not established |
| Verus stable BTreeMap::range (u64 keys) | exit 1; unsupported Range type and range function, not a proof rejection |

The full formal workflow also rejected all 62/62 proof mutations. The last
three exploratory outcomes are library/toolchain limitations, not successful
ordered-index proofs. A green probe step means the investigation ran and
retained evidence, not that the byte-key scan was verified. No custom tree,
new trusted specification, feature gate, toolchain change or production
index was introduced. Recommended next review decision: retain standard
BTreeMap; investigate upstream stable range and byte comparator specification
support (or a small independently reviewed library-spec contribution), with a
verified canonical-key wrapper if needed. Full iteration may be useful as
a reference but is O(n) and is not an acceptable silently substituted
high-throughput range implementation. Do not commit to production storage
before resolving the proof gap.

**Machine-checked application core.** `spec/v16_application_model.rs` uses a
mathematical Map<Seq<u8>, Entry>, not a tree. It defines initial state,
valid key metadata, unsigned-byte lexicographic interval membership, a
relational ordered-prefix Range contract including count/more, and Put and
DeleteRange transitions. `initial_valid`, `put_contract`, `delete_contract`,
and `lifecycle_witness` check metadata/revision bounds, exact previous values,
creation/update/recreation, removal of the matching set, preservation of
unrelated keys and no mutation on errors. The lifecycle witness demonstrates
non-vacuity, including an identical-value Put. This proves abstract keyspace
transitions, not the Python model or actual runtime, not an executable range
scan or existence of the ordered enumeration, not full logical-ID, slot,
transaction or client-boundary refinement.

**Exact CI evidence.** Commit `147d27b9807d7b5c42a41d3a9544f7211c88a5d8`:
[Rust CI 49838295645](https://github.com/ltseng3/rabia-rs/actions/runs/49838295645)
and [formal CI 49838295971](https://github.com/ltseng3/rabia-rs/actions/runs/49838295971)
both completed successfully. Rust debug/release tests, TCP and recovery
checks, Python/harness dry runs, formatting and Clippy with warnings denied,
parent/candidate SMT, pinned Verus `--no-cheating`, and original Coq all passed.
The pinned verifier reports 4 verified / 0 errors for the new model; source
SHA-256 `831e99f236a2c659ae4558888323433d2b5500a8794df2b7b16db5745a312969`.
All 62/62 mutation controls rejected with actual proof errors. The new
mutations (wrong Put revision, reset existing version, keep deleted keys)
each produced 3 verified / 1 error, exit 1. Downloaded and inspected
[formal artifact 17017609793](https://github.com/ltseng3/rabia-rs/actions/runs/49838295971/artifacts/17017609793)
(zip SHA-256 `460e316e7037e6c717da8f533cce4ac1bd2374d5e67d6e02848f413cabce7b12`).
`.github/workflows/rust.yml` adds the oracle as a separate job and relevant
path triggers; `.github/workflows/proofs.yml` adds the abstract model and
index investigation steps with evidence artifacts. `checks/check_verus_mutations.py`
adds three cases and copies the new spec to the isolated mutation workspace.
No claim that the later documentation/probe commits are covered by the
147d27b checkpoint; see their individual CI runs.

**V16b review proposal.** Prefer one authoritative `BTreeMap` with canonical
owned byte keys and immutable shared values, subject to successful library
integration proof. Exact lookups, half-open intervals, prefix normalization
(including all-0xff), open ends, ascending byte order, current revision,
keys_only/count_only and prev_kv are the proposed initial subset. Keep full
count separate from limit; it can require scanning the entire matching set.
Reject unsupported sorting, historical options and unsupported filters
explicitly. Propose deterministic scan-work, response-byte and mutation
bounds; an oversized read returns an explicit error, and oversized
DeleteRange must be rejected before any mutation. Exact numerical thresholds,
error status mappings, normalization and resource-accounting rules require
owner review. No stable multi-request pagination before MVCC. Do not use
local pressure or wall-clock time to alter committed results. Proof plan:
byte comparison laws, content identity across allocations, exact interval
soundness/completeness/order, unrelated-key frame, revision and metadata
refinement, preflight atomicity and real negative controls.

**Outstanding acceptance gates.** This is a partial candidate, not a
completed verified V16a checkpoint. The local environment lacks network Git
clone, Rust/Verus/etcd and usable CloudLab credentials; remote CI supplied the
actual verification evidence above. The code checkpoint 147d27b passed both
full CI workflows; the subsequent dfe5669 probe checkpoint passed the full
formal workflow, and only README evidence updates follow it. Rust runtime,
reference model and oracle sources did not change after 147d27b. Full slot and logical-request
machine-checked composition, transaction validation/branch semantics,
physical byte-index proof spike and its negative controls, actual reply
refinement, observability increment and measured overhead are not complete.
Historical performance diagnosis is deferred per owner instruction. No
runtime instrumentation or performance claims are included in this increment. No new end-to-end, durability or strict
serializability claim. Independent review remains mandatory. Before V16b:
settle deterministic scan/result/affected-key/change-record limits, atomic
oversize failure, normalized wire schema, transaction semantics, logical ID
retirement, Range options/error mapping, and proof-backed index representation.
Do not merge into main or start the storage rewrite until the owner approves
the V16b decision gate.

## V15b.6 — bounded binary response coalescing (candidate)

Baseline: V15b.5 `94052531347c3584695eabfb205ed0b6d6a91ffe`.
Both [Rust](https://github.com/ltseng3/rabia-rs/actions/runs/49781558152)
and [formal](https://github.com/ltseng3/rabia-rs/actions/runs/49781558192)
gates passed for the baseline, including 59 proof mutations.

**Motivation from CloudLab quick experiments A and B.** A used one trial
per arm at the established 16 lanes / four consensus workers / 128
consensus batch / 64 transport batch / 250 clients / eight server cores /
16 client cores / four pipeline rounds / majority / 1 s recovery clock.
V15a achieved 2.294M ops/s, p99 10.34 ms, worst learned fraction 1.89%.
V15b.2 already showed 95.83% learned at the worst replica, before byte
credits or binary KV. V15b.5 at 64 MiB achieved 2.250M ops/s, p99
114.99 ms, worst learned fraction 86.42%. Larger queues did not restore
balance. The indexed store reduced application CPU from 37.47% to
19.70% of a core versus V15b.4 at 64 MiB.

B used the same revision and controlled open-loop rates, one second
warmup and five seconds measured. All ten cases completed with no
reported rejected/unknown operations, outbound/future drops or retained
pool refusals. At 1.3M offered ops/s, scalar 4B/8B completed 1.300M
(p99 4.56 ms), RC01 4B/8B completed 0.984M (p99 22.56 ms).
Mean server client-worker CPU was 0.455 versus 3.937 core equivalents,
the latter about 98.4% of four workers. Application CPU was 14.40%
versus 15.13% of one core. These single trials point to binary client
I/O as a bottleneck, not a causal proof. At controlled rates the worst
learned fraction stayed below 4%. Binary 16B/256B at 150K offered
completed 149,990 ops/s; 1KiB at 40K and 4KiB at 10K had p99 25.54
and 62.50 ms respectively. Binary TB1 combined 99.71% of submitted
batches, mean 19.36 operations, so retain the existing batch scheduler.

**Implementation.** The real RC01 success-reply path calls
`runtime/binary_reply.rs::write_group`. Replace up to four asynchronous
writes per present value (length, tag, value length, bytes) with a
vectored write of headers and borrowed immutable value slices. Preserve
the exact RC01 byte stream, absent versus empty values, FIFO replies,
group-level overload responses, 30-second group deadline, scalar path,
RB11 peer format and admission/consensus/application semantics.
Gather only the contiguous ready prefix using oneshot try_recv; flush
before waiting on an unresolved receiver, on a soft 64 KiB wire-byte
target, or at group end. A single larger value is sent directly.
No extra batching timer and no copying of value bytes. Hold reply owners
until the corresponding write finishes. Advance IoSlices after every
short write; zero progress returns WriteZero, errors terminate the
connection under the existing unknown-outcome semantics. Maximum 64
reply owners, 64 nine-byte headers and 128 iovecs per group; no new
unbounded queue. The soft target is not a new admission or wire limit.
Existing oneshot queues and retained pools still own pending values.

**Tradeoffs.** Vectored I/O amortizes syscall/wakeup costs when several
replies are already ready, without copying large values. It adds a
bounded descriptor array and try_recv per reply. A ready prefix can
be fragmented by scheduling; the implementation does not promise one
syscall per group, especially on short writes or backpressure. It can
delay an earlier ready reply briefly while collecting later ready
ones, but does not wait for another chunk to apply. No new claim of
throughput improvement until matched CloudLab evidence. This is a
trusted Tokio adapter change, not an end-to-end codec/refinement proof.
No changed consensus/proof source, reference lock, threshold, coin,
recovery or dependencies.

**Verification.** New tests exercise 64 ready small replies in one
logical vectored write, exact absent/empty/binary/large framing across
forced short writes, ready-prefix delivery before an unresolved reply,
and zero-progress failure. Preserve existing TCP integration, split
groups, overload, mixed-format, recovery, Rust debug/release/fmt/Clippy,
all Verus/SMT/Coq gates and 59 negative controls. Exact candidate CI
evidence is required before acceptance.

**Roadmap.** P1: measure response write calls/bytes/duration using
low-overhead counters (distinguish actual write calls from logical
frames and report per-worker overhead); compare baseline and candidate
at identical 4B/8B rates 800K/1M/1.3M and 256B TB1/TB16/TB64, 1KiB
and 4KiB arms, three alternating repetitions. Diagnose saturation
imbalance separately: V15a/V15b.1/V15b.2 matched, then majority/all-n
diagnostic (all-n not production fault tolerance), worker counts and
load threshold sweep. Add consensus/merge/application/response timing
to explain large-value latency; do not infer network saturation from
aggregate CPU. P2: distinguish live and expired retained charges and
collection cost, evaluate bounded reuse of peer receive scratch buffers,
investigate verified immutable identity equality fast path only if the
pinned toolchain supports it; exact content fallback remains mandatory.
Retained history still exhausts finite pools; keep short controlled
binary runs and explicitly bounded-lifetime service until safe
reclamation/recovery design is approved. No changes to indexed store or
microbatching planned without evidence. Global trace refinement, verified
codec, client linearizability and independent review remain open.

## V15b.5c — binary microbatching across client groups

The router can concatenate eligible RC01 chunks into one consensus batch.
The combined body has one operation count followed by the original operation
sequences. Each original reply stays paired with its operation and admission
credit. Batch formation uses `RABIA_CONSENSUS_BATCH`,
`RABIA_BINARY_BATCH_TARGET_BYTES` (default 256 KiB), the 1.5 MiB hard body
limit, and `RABIA_BATCH_WAIT_US`. The byte target applies to the encoded
binary body. A singleton can exceed the target within the hard limit.
Positive batching wait lets independent submissions aggregate. A format
change flushes the pending batch, keeping the scalar wire path and binary
wire path usable on the same replica.

After a split group's chunk applies, a continuation makes its next chunk
eligible. The original chunk dependency still controls group order across
lanes. The router can submit unrelated local work while the dependency is
pending. The existing admission credits bound the number of such
continuations and remain charged through application. Other requests can
interleave between a group's chunks. Group submission has ordered replies
and a shared admission result. Future etcd transactions must be represented
as a single deterministic application operation with separate atomicity
semantics.

A combined body needs another contiguous allocation. The router reserves
that allocation against the retained client pool before copying. If the
reservation fails, it submits the original, already-credited chunks. This
avoids waiting on memory held by work already admitted. The tradeoffs are
additional copying during successful merges, possible fallback at high
retained pressure, and scheduling overhead for split groups. The scalar
pending path still uses its existing representation. The manifest records
the target. Server diagnostics report submitted binary body bytes, binary
batches, combined batches and merge fallbacks.

Rust tests cover aggregation, capacity fallback, and unrelated progress
while a split group is waiting for apply. A real three-replica RC01 load
driver checks that independent groups combine. Cross-lane group order is
also exercised by the TCP smoke test. The continuation scheduler and
whole-runtime refinement remain outside the per-operation Verus proof.
The consensus equality path keeps its complete byte comparison. The pinned
Verus smart-pointer specifications used here provide no allocation-identity
contract for `Arc::ptr_eq`. Equality optimization and matched CloudLab
throughput and latency comparisons remain open.

Local verification passed 91 Rust tests in debug and release, the
four-million-entry scalar index stress test, 57 Python harness tests,
15 TCP process configurations, fmt, and Clippy with warnings denied.
Parent and candidate SMT runs both returned the 15/15 and 11/11 expected
results. Verus `0.2026.10.18.7d82994` with `--no-cheating` passed all entry
points, including 30 verified items in the binary store entry point.
All 59 negative proof controls were rejected through proof errors.
Coq 8.20.1 reproduced the pinned original proof and its assumption report.

## V15b.5b — verified indexed binary point operations

The TCP application owner now uses the same `BinaryStore` for RC01 and
legacy scalar operations. A B-tree indexed by a verified full-key
fingerprint selects a bucket. A complete byte comparison then selects the
entry. Each bucket owns its entries and previous values. The scalar
handle table and the second, linear scan over the original scalar store
are gone from the TCP path. Legacy scalar keys and values still use
inline big-endian bytes. Binary keys and values borrow checked ranges of
immutable retained payloads. Equal byte strings identify the same key
across the two client formats and across allocations.

The no-cheating Verus entry point at `spec/binary_store_entry.rs` checks
the executable source. The model gives each byte sequence an optional
byte-sequence value. GET returns the prior mapping. PUT and DELETE
return the prior mapping and set just the requested key. The contracts
preserve the distinction between an empty value and absence and verify
the shared-range projection. The proof uses the pinned Verus standard
library's numeric B-tree, slice, wrapping arithmetic and Arc contracts.
It adds eight negative controls for key identity, value updates, previous
values and range selection. The historically scalar standalone ledger
and its original proofs remain available.

A lookup costs one tree lookup plus full comparison of the candidate
bucket. Large collision buckets still require a scan, since the
fingerprint has no collision-resistance guarantee. The index order is by
fingerprint. An etcd v3 Range adapter will need a verified byte-ordered
index or another proved way to serve byte-ordered ranges. Tombstones and
decided logs still retain objects. The decoder, batch-application loop,
and global runtime refinement are separate proof obligations. A bounded
concurrent TCP test compares observed replies and final reads with a
reference map, and mixed-format TCP checks cover applied mutations and
retries after an unrepresentable scalar reply.

## V15b.5a — queue diagnostics, capacity outcomes, and RC01 workloads

This checkpoint starts at V15b.4 (`eb27f58217082905c68494469cd2c9d276d70547`).
It measures resource pressure and clarifies client outcomes. The workflow
still uses the existing Rabia quorum, slot, recovery-source rotation,
and RB11/RC01 formats.

- Peer samples report separate count and byte refusals, plus live and peak
  credited bytes and messages for each source-to-destination queue. The
  byte check comes first. A frame refused there increments only byte
  refusals. Successful reservations remain credited through writes,
  reconnects, and cancellation. The aggregate live gauges sum destinations.
  The aggregate peaks are the largest per-destination peaks. The legacy
  cumulative drop counter remains available. Tracking adds atomic updates
  to enqueue and release, so measurement overhead belongs in any comparison.
- Recovery samples distinguish future-message slot, count and byte refusals.
  They record nonempty catch-up pages and framed bytes offered to dispatch.
  These counters describe work generated by the ordering owner. Delivery is
  observable separately through outbound drops and replica progress.
  `RABIA_FUTURE_CONSENSUS_BYTES_PER_LANE` and `RABIA_CATCHUP_PAGE_BYTES` default
  to 4 MiB. The existing count bounds still apply. Configuration requires
  room for one largest possible framed message of the corresponding kind.
  Increasing page size can raise burst traffic and compete with live consensus.
- The Rust client attaches a typed `SubmissionError` to relevant I/O errors.
  Downcast the inner error for `RejectedBeforeAdmission`, `Unknown` with
  the count of confirmed leading replies, or `AppliedResponseUnrepresentable`.
  An unknown suffix can have executed. A fresh submission receives a new
  identity, so retrying has no exactly-once guarantee. Opening a connection
  or writing the binary handshake can still fail before a request is sent.
- A bounded-lifetime TCP test fills the local retained history far enough
  to refuse a valid request, checks the refused key remains absent, and
  reads back the previously committed bytes. Admission reserves local
  operation and framed-byte credits. Replica-local retained pools have
  separate history lifetimes. Peer capacity exhaustion can prevent progress
  even after local admission. A catch-up page limit controls delivery work
  but provides no reservation for new remote history. History stays available
  on live replicas that have retained it. A restart or recovery policy that
  reclaims history requires an independent design and proof.
- The existing CloudLab harness accepts `client_protocol: "binary"` with
  `key_bytes`, `value_bytes`, `keys`, and `write_pct`. The driver uses RC01
  for persistent or single-operation connections and sends big-endian keys
  with deterministic seeded values. The suite validates the largest possible
  group against the body cap and records effective byte settings in each
  case and manifest. Reports preserve completed ops/s and p50/p95/p99 and add
  p99.9 plus framed request and response B/s as seen by the client driver.
  Framed B/s includes complete late and overload replies and excludes the
  connection preface, TCP overhead and peer replication. It is a driver metric,
  so it can differ from NIC counters. The initial suite starts empty and
  uses a one-second warmup with the configured write mix. A read-only suite
  needs explicit preloading to measure hits.

Run the initial suite on the configured CloudLab controller.

```sh
python3 experiments/run.py --topology experiments/topologies/apt5_three.json   --suite experiments/suites/binary-quick.json
```

For scalar diagnosis, compare V15b.3 and V15b.4 at the same peer queue budget
before varying the budget. Check per-replica learning and queue pressure over
time. With 256 maximum-size scalar frames the new recovery byte caps cannot
bind at their defaults. The scalar comparison and sustained binary
performance measurements require CloudLab runs. Local loopback checks
exercise the workload and reporting paths.

The long-term target is a formally verified, high-throughput leaderless KV
service with an etcd v3 API adapter. Keep byte-key state and previous-value
semantics deterministic under the global order. Capacity and transport
outcomes belong at the adapter boundary. Revision, range, transaction, and
watch semantics need their own specifications. A per-operation application
proof does not establish runtime trace refinement or client-visible linearizability.

## V15b.4 — binary KV, RB11, and byte limits

This candidate builds on V15b.3 (`a401803bba64bc205e41a4f62dd9c6958341f4c0`).
The TCP service accepts arbitrary byte strings for Get, Put and Delete,
including empty keys, empty values, NULs and non-UTF-8 bytes. Put and Delete
return the previous value. Absence and a present empty value have distinct
encodings. Use the Rust `runtime::submit_binary` API with
`request::BinaryOperation`, or use hexadecimal arguments at the CLI.

```sh
cargo run --locked --bin rabia-cli -- 127.0.0.1:8001 put-hex 00ff 8000fe
cargo run --locked --bin rabia-cli -- 127.0.0.1:8001 get-hex 00ff
cargo run --locked --bin rabia-cli -- 127.0.0.1:8001 delete-hex 00ff
```

A present value prints as lowercase hex, including a blank line for an empty
value. The CLI prints `none` for absence. Legacy clients can still use
decimal arguments and their original client wire formats. A scalar key is its
four big-endian bytes and a scalar value is its eight big-endian bytes. Both
client formats access the same keys. If a scalar operation returns a previous
value of any other length, its reply is `04` and the Rust scalar client
reports an error. A Put or Delete with that reply has already applied. The
standalone explicit-request-ID Engine and Ledger retain the scalar API.

### Wire format

All integers are unsigned and big-endian. Upgrade every peer to RB11 and start
a fresh cluster. The handshake rejects RB10 before reading its remaining fields.

| Format | Encoding and hard bounds |
| --- | --- |
| Legacy client | Original nonzero `u16` frame length and scalar request, group and response tags. A scalar reply can also be `04` as described above. |
| Binary client | `00 00 52 43 30 31` (`u16(0)` followed by `RC01`) once per connection. Then each request and reply uses a nonzero `u32` body length. |
| Binary request body | `u8 count` followed by 1–64 operations. Each operation starts with `u8 tag` (0 Get, 1 Put, 2 Delete), `u32 key_len` and the key. Put adds `u32 value_len` and the value. The body cap is 1,572,864 bytes. Each key and value is capped at 1,572,854 bytes, subject to the combined body cap. |
| Binary reply body | `00` for absence or `01 + u32 len + bytes` for a present previous value. The origin sends one reply per operation in request order. The single group reply `03` means pre-admission overload. |
| RB11 peer | A nonzero `u32` body length with a 1,572,922-byte cap. The existing message tags and 39-byte command head are retained. Command operation tag `03` with zero scalar key and value identifies a binary body in place of the scalar count and tail. Its body format matches the binary client body and accepts 1–128 operations. Requests, proposals, states, known votes and decisions all use this codec. |

The readers reject excessive frame sizes before allocating a body-sized buffer.
The binary parser requires valid tags, exact lengths, an in-range count and
complete consumption before the request reaches the router or peer consensus
code. The peer decoder checks lengths before copying binary data into retained
storage. A rejected client group admits zero operations.

### Resource accounting and execution

| Area | Enforcement |
| --- | --- |
| Admission | The router acquires both `RABIA_ADMISSION_OPERATIONS` (default 32,768) and `RABIA_ADMISSION_BYTES` (default 32 MiB) for a whole group. Scalar operations each cost 42 bytes, the size of the larger legacy request including its prefix. Binary groups cost the sum of the final batch body lengths plus four bytes per batch. Both credits survive queue removal and client disconnect until application delivers or disposes of all the group's replies. Queue, operation or byte refusal sends overload. |
| Batch formation | The configured `RABIA_CONSENSUS_BATCH` count applies to both formats. Binary groups split at operation boundaries against a 256 KiB target, with a singleton allowed up to the hard body cap. The origin waits for the preceding chunk to apply before admitting the next chunk, so a lane change cannot reorder operations within the group. The group has one admission outcome and can span multiple consensus slots. Other clients can interleave between chunks. The router can hold other local submissions behind a split group. Recovery ticks go directly from peer I/O to lane workers during this wait. |
| Retained binary allocations | Independent per-replica `RABIA_RETAINED_CLIENT_BYTES` and `RABIA_RETAINED_PEER_BYTES` pools default to 512 MiB each. Each body reserves its backing capacity plus 192 bytes for ownership and tracking. The client pool also reserves partial reads and overlapping input/output while splitting. Clones share the same allocation across ingress, known/pending batches, active and future consensus, decisions, replay, merge, application, stored keys/values and replies. Exact duplicate bodies can reuse allocation within a pool after a full byte comparison. Released reservations return immediately. Published allocations become reclaimable when the last strong reference is gone and are collected under byte pressure. Client pool exhaustion returns overload. Peer pool exhaustion counts and drops that frame so existing replay can retry. Retained log entries keep their bytes until the cluster is discarded. Sustained exhaustion can prevent progress. |
| Speculative consensus and recovery | Each lane caps future consensus at 256 messages and 4 MiB of framed bytes. Duplicate checks precede charging, and replay or supersession subtracts the charge. A catch-up response emits up to 256 consecutive decisions or 4 MiB of framed bytes, whichever comes first. The requester continues from its next missing slot. Sparse learned decisions and installed logs share their payloads with the retained pools. |
| Peer outbound and transient I/O | Each destination's `RABIA_PEER_QUEUE_BYTES` charges the capacity of its complete framed buffers, including the four-byte prefix, through dequeue, partial writes, and reconnect/retry. The default is `(queue capacity + peer batch count) × 3,751` clamped to one maximum framed message through 64 MiB. Writers use bounded vectored I/O over the credited frames. Each dispatch worker also has at most one frame in encoding/handoff. Peer readers have one capped scratch frame and a 32 KiB prefetch buffer per accepted connection, with at most `2 × replicas + 8` accepted peer connections. Binary client replies stream directly from shared bytes. Per-client prefetch, scalar frames, queue descriptors and state metadata retain their connection, entry, operation and slot count bounds. |

The byte settings accept integer byte counts up to 2 GiB on x86-64. The
admission minimum is one byte, the retained-pool minimum is 1,573,056 bytes,
and the peer queue minimum is 1,572,926 bytes. `RABIA_STATS=1` reports
`admission_live_bytes`, `future_consensus_bytes`,
`retained_client_refusals`, `retained_peer_refusals`,
`retained_client_charged_bytes` and `retained_peer_charged_bytes`. Charged
bytes include published bodies that are awaiting collection.
These budgets cover variable payload allocations and framed traffic. Process
RSS also includes allocator overhead, runtime stacks, socket buffers, fixed
queue and state structures, and separately bounded temporary I/O. This is
still an in-memory, bounded-slot service with no log compaction.

### Implementation and verification scope

- `rules.rs`, `payload.rs`, `batch.rs`, `ledger.rs` and `pipeline.rs` carry
  binary content in an immutable shared tail. The executable agreement rule
  compares the complete byte sequence along with command metadata. The
  scalar singleton projection and reserved idle marker reject binary tails.
- `binary.rs` defines the canonical operation sequence and the byte-key
  adapter over the existing sequential Store. Stable, local handles support
  lookups and previous-value operations. Keys and responses share immutable
  ranges of the command bytes. Handles never cross the wire.
- `wire.rs`, `runtime.rs`, `byte_pool.rs` and `smr.rs` implement the codecs,
  framing, client batching, lifetime reservations, bounded I/O and recovery
  budgets described above. `request.rs` and `rabia-cli` expose the binary API.
- The Rust tests exercise golden encodings, boundary lengths, truncation,
  trailing data, complete-content equality, credit lifetime and
  byte-limited recovery. `checks/binary_smoke.py` runs three TCP replicas
  through binary operations, cross-lane ordering, scalar interoperability,
  overload with no mutation and pause/resume catch-up. The proof suite adds a
  mutation that removes binary contents from agreement.

Verus checks the shared binary representation and exact consensus equality
without new trusted bodies or assumptions. The byte-key adapter, codecs,
resource accounting and TCP integration have executable tests. Global runtime
refinement, codec verification, client-visible linearizability, independent
review and matched performance measurements remain open.

Local verification used Rust 1.99.1, Verus 0.2026.10.18.7d82994, Z3 4.13.3.0
and Coq 8.20.1. The 86 regular Rust tests passed in debug and release.
The ignored four-million-entry KV index stress test also passed when run
explicitly. Rustfmt, Clippy with warnings denied, 57 Python harness tests,
the harness dry runs and all 14 local process smoke configurations passed.
Both parent and candidate passed the SMT gates (15/15 and 11/11). The
no-cheating Verus gates passed, and all 51 deliberate mutations were rejected
by the prover. The checked-in reference pin reproduced the original Coq proof
and its assumption report.

## V15b.2 — prior dynamic scalar command candidate

Candidate branch `dev/v15b-dynamic-command` starts at the green V15b.1
`6aef9f5676254d8fd5d952fe00f2f748e14e2c0b` ([Rust CI](https://github.com/ltseng3/rabia-rs/actions/runs/49704462226),
[formal CI](https://github.com/ltseng3/rabia-rs/actions/runs/49704462230)).
Do not deploy this candidate unless exact-revision gates pass. The validated
V15b.1 branch remains available.

**Dynamic consensus representation.** Replace the 127-element inline optional
tail with a private immutable `Tail` containing an optional shared
`Arc<Vec<BatchItem>>`. The constructor bounds the actual length, singleton
and idle commands allocate no tail, and all tail positions are actual
entries (holes/padding are unrepresentable). Command metadata and scalar
head stay inline. Command, Value, Vote, Message, Envelope, effects and
decisions are non-Copy; explicit clones preserve the immutable referent.
The existing Replica/Orderer, logs, future-consensus buffer, sparse learned
decisions, merger and codec use the same new types; no alternative consensus
implementation. Batch construction and decoding move actual entries into
the shared allocation. The existing 128-operation bound, scalar request
encoding, RB09 version, u16 framing and all consensus/merge/recovery
policies are unchanged.

**Proof migration.** Verus Vec identity is not assumed equivalent to its
contents. ExactEq now exposes a logical model; CommandModel includes every
identity field, operation, scalar key/value and the entire ordered tail
sequence. ValueModel and VoteModel retain their distinctions. Agreement,
conflict and uniformity predicates compare complete logical models, while
chosen-candidate witnesses and log insertion/removal preserve actual
stored values. Sharing has a referent-preservation contract. The
representation replaces implicit absent padding with actual tail length:
for canonical V15b.1 commands, removing trailing None entries preserves
every operation and complete-payload equality. An absent interior entry
cannot be constructed in the new representation. Malformed operation tags
and scalar values still undergo the same validation. The singleton ledger
continues to reject nonempty tails. No new assume/admit/external_body or
new application-specific trusted clone contract. Existing formal model
files and reference lock remain unchanged. This is a local proof migration,
not established global refinement; an explicit old-to-new correspondence
theorem and independent review remain required. Mutation anchors are adapted
to the new tail iteration and singleton guard, with new length/bound
controls. No claim of CI success until observed.

**Performance tradeoffs.** Command, Value and Vote descriptors should be
below 128 bytes (test asserts this), versus 5120 bytes for inline Command
on the prior x86-64 build. Actual entries are allocated only when needed;
copies across queues and retained state become small descriptors plus
reference count increments. Full-size tails now incur a Vec allocation
and an Arc allocation on construction or decode, pointer indirection,
allocator pressure and atomic reference-count traffic. Multiple network
messages can still independently allocate equal tails. Full content
comparison remains O(actual tail length), never a hash-only comparison.
No change to on-wire bytes or network replication factor. Reference-count
retention is not log garbage collection. Compare matched V14/V15a/V15b.1
runs, including small and full batches, CPU, p99, memory high-water and
recovery counters; no measured speedup claimed.

**Scope at the V15b.2 checkpoint.** Binary keys/values, variable-size request/response
and peer codecs, u32 frame lengths and complete byte accounting remain
unfinished; this candidate is the scalar ownership migration, not a full
etcd-compatible API. Do not enable bigger payload sizes before explicit
allocation and queue budgets are in place. Current count bounds still
limit the maximum number of scalar entries; they are not a complete
allocator-byte bound. Follow the V15–V20 roadmap below.

## V15b.1 — non-Copy receipt/selection and verified shared bytes (candidate)

This is the first **partial** V15b migration, based on V15a formatting-fixed
`71d0624f92a197dca1d7cfdaffaa1680a60a3921`. Both exact-revision
[Rust](https://github.com/ltseng3/rabia-rs/actions/runs/49700459583) and
[formal](https://github.com/ltseng3/rabia-rs/actions/runs/49700459489) CI
passed for that baseline. Three matched CloudLab trials per version
(4-byte keys/8-byte values) gave mean 2.293M ops/s V14 versus 2.274M V15a
(-0.82%) and mean trial p99 9.64 versus 12.26 ms (+27%); CPU nearly unchanged.
The sequential, small-sample trial comparison cannot establish equivalence
or causation for the tail latency increase.

**Ownership changes in the real executable path.** The sender-indexed
`SenderRow<T>` no longer requires Copy. Initialize a row with empty entries
and move the local value into its exact sender cell once. An occupied
insertion returns the *incoming* value untouched (`Record::Occupied`)
and leaves the original entry and count unchanged; the actual Collector
borrows the original to classify exact equality, without cloning either.
The proof contract still covers exact membership, threshold, first
receipt, count and non-overwrite. A full or out-of-bounds row retains its
original behavior. The existing executable ExactEq trait now takes
references and has no Copy bound; exact mathematical equality remains
its contract. The actual uniform rule scans references using
`uniform_ref`, preserving the existing `uniform_ok` contract through
a projection of the returned borrowed winner. Its existing owned
wrapper copies only the selected value, for compatibility with the
current concrete Command. The other rules retain their original
concrete types and decision semantics. Value/Vote equality borrows
their contents. No ID-only or hash-only agreement.

**Shared bytes.** The pinned Verus compiler's own rc_arc test demonstrates
referent-preserving Arc clone (see
[upstream pinned test](https://github.com/verus-lang/verus/blob/7d829946231d6413a398f6e4160cdfe951261dad/source/rust_verify_test/tests/std.rs)).
`SharedPayload` wraps Arc<Payload>; its constructor, share,
immutable access and exact content comparison have executable contracts
expressed over Seq<u8>. The real peer dispatcher/writer now uses this
type directly rather than manually sharing Arc<Payload>. No added
trusted body or new assumption. The standard library Arc model and
Rust memory safety remain in the TCB, and this is not a whole-runtime
ownership/refinement proof. Note that arbitrary Vec structural spec
equality is not assumed equivalent to its contents; the new shared
payload contract uses the sequence view explicitly.

**Tradeoffs and measurement.** Borrowed receipt classification avoids
unnecessary large-value copies at the source level, and an owned
uniform winner is materialized only at return. The initialization
path now performs one extra indexed write; occupied classification
reads the stored entry after record. No new allocations per receipt.
Arc sharing remains one reference count increment per additional
owner; transport allocation and frame format are unchanged from V15a.
Compiler optimizations may already remove copies; do not infer a
speedup from source inspection. Compare with V14 and V15a at identical
batch sizes and idle/recovery policy; record p50/p99, CPU, learned fraction,
future buffer occupancy and drops. The tested scalar workload is not
a large-value benchmark.

**Verification.** Reuse the actual verified row and round rule files,
not a second consensus implementation. Retain the original 44 proof
negative controls (adapt the existing duplicate-count anchor to the
new occupied return), add wrong self sender, overwrite first receipt,
ignore mixed payload and wrong shared referent mutations. Add Rust
coverage of non-Copy shared binary entries, conflict and frozen row,
a non-Copy borrowed uniform selection (ordinary Rust test fixture),
and content/lifetime checks of SharedPayload. Existing SMT, original
Coq, Verus, Rust debug/release, formatting, Clippy and TCP gates remain
mandatory. CI evidence must match this source revision.

**Remaining V15b work.** This increment removes the Copy bound in the
actual sender row, Collector and uniform selection kernel and proves
a shared byte owner's logical content preservation. Command/Value/Vote
are still inline scalar Copy types in production, and the wire and KV
API are unchanged. This does not yet implement variable-size KV or
dynamic full consensus batches. Next migrate the concrete command to
an immutable, complete ordered payload view; generalize the remaining
vote/candidate rules, logs, ledger/application and runtime ownership
transfers to that view, prove compatibility with scalar semantics
and retain original formal baselines. Then introduce binary keys and
values, explicit canonical bounded codecs and count+byte admission,
including catch-up and lifetime retention accounting. No new quorum,
coin, idle, recovery or membership semantics. Keep the roadmap below.

## V15a — immutable binary payload foundation (experimental, incomplete V15)

V14 performance checkpoint: `199ac463020c12c445bfa92da183d78e7765fa3b` (both
[Rust](https://github.com/ltseng3/rabia-rs/actions/runs/49661565631) and
[formal](https://github.com/ltseng3/rabia-rs/actions/runs/49661565582) CI passed).
CloudLab majority, 16 lanes, four consensus workers, four pipeline rounds,
128 consensus operations, 64 transport operations, 500 us batch wait,
1 s recovery, 250 clients, eight server and 16 client cores: approximately
2.294M ops/s and mean trial p99 9.93 ms; peak 2.301M in the wider lane sweep.
These are short closed-loop in-memory experiments, not durable etcd
benchmarks. Disabling idle proposals stalled all 18 trials of the factorial
experiment; keep the existing idle policy. Keep this checkpoint intact.

**Implemented in V15a.** New `src/payload.rs` owns a private variable-length
`Vec<u8>`, exposes only immutable access and moves the existing allocation
through a constructor that rejects lengths above the caller's limit. The
logical view is the complete ordered byte sequence, not pointer identity or
a digest. Exact equality checks length and every byte; empty bytes are
valid payloads. The pure additive budget predicate checks an integer sum
without overflow; the separate frame predicate rejects zero and excessive
lengths. The latter is now used in the real runtime reader, writer and
client reply framing. Dispatch wraps existing encoded peer frames in
`Arc<Payload>` once, sharing the same immutable allocation across peer
writer queues. Coalescing and frame bytes are unchanged. The existing
2-byte prefix and MAX_FRAME=3747 remain in force. The internal constructor
bound includes the two prefix bytes. No new runtime limits are introduced.
The byte-budget predicate is groundwork, not an implemented byte-reservation
system. Payload equality is not yet the consensus equality function.

**Tradeoffs and proof boundary.** Use an owned Vec in the verified kernel
and ordinary Rust Arc at the runtime boundary, rather than assuming a new
axiom about reference counting or clone. The pinned vstd describes Vec
contents and Arc construction; complete shared-command ownership/equality
refinement has not been established. Arc<Vec-like owner> adds an indirection
and retains the encoder Vec capacity (including slack) while avoiding the
Vec-to-Arc-slice data copy; any CPU or memory benefit must be measured.
Exact equality is linear in payload length, not constant-time hash
equality. The new byte helpers' contracts are checked on the actual source
compiled by Cargo; Arc sharing, TCP framing as a whole, and the runtime
call chain remain outside that local proof. No new trusted bodies or
assumptions. Existing consensus value, request, KV, ledger, sender-row,
identity, threshold, idle, merge and recovery semantics are unchanged.
This first increment does NOT yet accept variable-size KV requests or
make Command dynamic. It is deliberately smaller than the approved full V15
scope; not a second consensus implementation or a substitute for migrating
the actual verified core.

**Verification gates.** Add standalone no-cheating Verus CI with source
digest, revision, tool version and raw output; add five proof-level
mutations (length bound, ignored contents, ignored length, incorrect
byte accounting, empty frame). Keep all 39 existing mutations and original
proof/SMT gates; the workflow compares parent and candidate SMT. New Rust
tests cover empty/binary and variable-length payloads up to 64 KiB,
different allocations with equal content, changed final byte, unequal
lengths, constructor boundaries, byte-budget overflow and Arc lifetime.
Existing TCP and Rust debug/release/fmt/Clippy gates remain mandatory.
Exact-revision CI and matched CloudLab evidence are required; no performance
or verification success claimed in advance. Independent review and global
runtime refinement, provenance, codec proof and client linearizability
remain open.

### Roadmap toward an etcd-compatible service

- **V15 (representation):** finish immutable binary key/value and dynamic
  complete-batch representation, using exact ordered contents for agreement.
  Replace Copy-based command/vote paths incrementally and prove the same
  executable rules against the new logical view; retain the original proof
  baselines. No hash-only agreement. Investigate verified clone/ownership
  before deciding Arc strategy; no unproved shared-ownership contract.
  Migrate client and peer codecs together with a new protocol version,
  bounded u32 framing, exact operation/byte accounting for admission,
  batching, future traffic and catch-up. Proposed *targets*, not enabled
  settings: 128 ops, 256 KiB target batch, hard cap sufficient for a single
  maximum-sized request (etcd v3.6 1.5 MiB default client request limit
  is a compatibility target, not a raw value cap). Reject malformed lengths
  before allocating, never silently truncate. Specify exact hard limits
  and oversize-group behavior before activation; count retained capacity,
  not just logical lengths. Regress against 4-byte keys/8-byte values and
  measure binary values 64 B through 4 KiB, payload bytes/s and NIC traffic.
- **V16 (sequential application):** binary ordered key index, Range, Put,
  DeleteRange, Txn, key metadata and deduplication. Revision is separate
  from consensus slot: advance once per committed modifying logical request
  (including same-value Put), not for read-only requests, no-op delete,
  cached duplicates or empty slots. Evaluate transactions against the
  globally ordered state, validate/stage the selected branch and publish
  atomically with one revision; no extra distributed commit protocol.
  Emit ordered changes for MVCC. Start a minimal pinned etcd v3.6
  gRPC/protobuf adapter and differential tests here. Preserve existing
  application semantics until explicitly migrated; etcd prev_kv is an
  optional response, not identical to today's unconditional previous value.
- **V17 (history):** MVCC main/sub revisions, historical Range, watch order
  and transaction grouping, compaction. Prove logical equivalence of the
  live index and retained versions; specify retention/error boundaries.
- **V18 (durability):** persistent protocol and application state, WAL,
  durable acknowledgment, snapshots, restart/crash recovery, safe log and
  dedup retention. Crash-stop safety is insufficient for crash recovery.
- **V19 (service):** leases with ordered expiration, authentication,
  authorization, membership and maintenance. Do not use local wall clocks
  to independently mutate replicated KV state.
- **V20 (interoperability):** etcdctl and standard client differential tests,
  robustness/Jepsen and Kubernetes integration; compare equal consistency,
  durability, payload sizes, key populations and hardware. API compatibility,
  not etcd on-disk format or mixed Raft/Rabia cluster compatibility.

Cross-cutting gates at each stage: preserve reference lock and original
theorems, record exact CI evidence, prove actual executable transitions
without assume/admit/external_body, extend negative controls, test fault
paths, document TCB and open refinement gaps, obtain independent review
before release. No further idle, dissemination, quorum, clock or recovery
algorithm changes are included in V15a. Larger values magnify log and
dedup retention; the current bounded-slot, in-memory service cannot claim
production etcd durability or indefinite operation.

## V14 consensus batches up to 128 operations

`RABIA_CONSENSUS_BATCH` and the experiment suite's `consensus_batches` accept `1..128`. The standalone engine uses the same maximum for local submissions and individual consensus batches. A command has one inline head and up to 127 tail entries. Consensus still compares the complete ordered command. The router's default batch setting is 1, and client transport groups are capped at 64 operations.

Peers use `RB09` to advertise the larger decoder. Start a fresh cluster with matching builds and proposal modes. A receiver rejects the old `RB08` preamble before reading the other handshake fields. The batch count remains one byte and the frame length remains two bytes. The peer frame length guard is 3,747 payload bytes. The stateless wire format still carries the same identity fields in each inline entry.

**Example.** Two clients can each submit a group of 64 operations to replica 0. With a batch size of 128 and a positive `RABIA_BATCH_WAIT_US`, the router can combine both groups in arrival order into one consensus command. It registers the 128 replies with the batch ID and routes the command to one lane. The origin delivers each result to its original connection in group order after apply. When the deadline expires before the next group arrives, the router flushes the operations it has. With zero wait, one 64-operation input group flushes immediately.

### Throughput and latency trade-offs

- Full batches of 128 need about 8,600 useful slots per second to complete 1.1M operations per second, compared with about 17,200 at 64. This can amortize consensus round trips, per-batch registration, and slot handoffs when the router fills batches.
- The encoded batch body grows from 1,867 to 3,723 bytes. Full proposals, states, votes, and decisions each carry that body where applicable. At a fixed operation rate, larger batches amortize framing and message processing. The operation payload bytes per second stay roughly proportional to throughput. With the existing 256-slot catch-up page, a full page of decision frames can grow from about 481 KB to 956 KB before transport overhead.
- The larger inline command affects Rust value sizes even when the configured batch remains 64 or a slot is empty. On the x86-64 test build, `Command` and `Value` grew from 2,560 to 5,120 bytes each. Consensus state, deferred messages, retained commands, logs, and queues can use more memory or move more bytes per value. Window limits count slots and admission limits count operations. A 32-slot window can hold up to 4,096 operations at batch size 128, up from 2,048 at 64. Waiting for the next group and processing larger batches can raise p99, especially at lower load or during recovery.

On node4, compare two repetitions each at batch sizes 64 and 128 on the same build. The suite fixes group size at 64, batch wait at 500 µs, and lanes at 16 with four consensus workers. It keeps idle proposals enabled and the spreader off. The harness prints the per-trial profiles, archives the results, and prints the local download command.

```bash
python3 experiments/run.py --replicas 3 --suite experiments/suites/batch128.json
```

Check `Mean batch`, `Full %`, and `Mean oldest ms` alongside throughput, p99, drain, and peer CPU. Use the `nonempty` counter delta in `protocol-samples.csv` for useful slots per second. The suite offers 1.3M operations per second. Delivered load near that figure reaches the suite's offer limit. For an old-build comparison, include a separate V13 trial at batch size 64 with the same parameters. That comparison exposes the cost of the larger inline representation even when the configured batch size is 64 on both builds.

### V14: buffer consensus traffic beyond the execution window (experimental)

The CloudLab experiments motivated separating receive eligibility from execution eligibility. With batch 64 and the original four-round pipeline, V14 often completed about 280–300K ops/s, with a persistently lagging replica and heavy catch-up. Requiring all members in Weak-MVC and lengthening the recovery tick to 1s almost eliminated catch-up, but exposed long stalls. Enlarging the window to 16 rounds (256 global slots) raised the balanced all-member runs to about 500K ops/s; further enlargement did not improve that plateau. These observations motivate the change, but do not establish the number of discarded messages or prove a causal explanation. The old consensus receive path silently returned when the lane-local slot was at or beyond its execution ceiling. Such loss can force retransmission even on a reliable TCP connection; lag, historical catch-up and extra message processing may then amplify each other. V7 already retained future decisions independently of the execution window.

**Design.** For authenticated non-self consensus traffic outside the execution ceiling, retain the original sender, lane-local slot and exact full message in a separate BTreeMap indexed by slot. Each slot holds an arrival-ordered vector; exact retransmissions are deduplicated within that slot, not by sender alone (different phases and conflicting payloads are not collapsed). Validate command-bearing messages with the existing lane/payload validator before retention. Do not admit, stage, propose, vote or modify the active collector just because a future message arrived. Once the slot is current and below the existing ceiling, the existing pump replays the retained messages through the same receive handler, including ordinary command admission and phase validation. A learned decision for that slot takes precedence, removes its retained messages, and leaves later slots intact. The normal active deferred queue and its existing capacity are unchanged; future slots are not scanned while processing other slots. The merger still installs only a contiguous prefix, and the application order is unchanged.

**Resource policy.** Retain at most min(256, max_deferred) messages per lane, with no preallocation; the 256 limit is messages, not slots. At the V14 inline message size, this is about 1.3 MiB of message payload per lane, plus collection and allocation overhead (not a strict allocator-byte bound). The separate budget cannot consume the active deferred queue merely by accepting future traffic. If full, or if the slot is beyond max_log, explicitly count the rejected arrival and leave the existing retransmission/catch-up machinery to repair it. There is no eviction of previously accepted messages or extra catch-up request per arrival. A malicious or overloaded sender can still exhaust resources or cause a fail-closed validation error; this is a crash-stop trusted-peer design, not Byzantine protection. Overflow or missing traffic can still stall all-member consensus. The active deferred queue retains its prior fail-closed capacity policy.

**Observability.** The Future consensus stdout table and protocol-samples.csv expose cumulative received, retained, duplicate, dropped, replayed and superseded counts and sampled occupancy. Dropped means speculative-buffer overflow or out-of-log-range, not an outbound queue drop. Replayed means submitted to the existing handler, not a newly accepted vote or a local decision. Superseded means removed on installation without replay. On a successful lane transition, received = retained + duplicates + dropped and retained = buffered + replayed + superseded (validation failure terminates the lane and is not covered by this accounting). Replica totals combine asynchronous lane snapshots; peaks are sampled, not exact. The recovery clock still controls snapshots as well as retry traffic.

**Scope and verification.** No change to membership, quorum selection, coin, wire format, sparse decision learning, retry clock, merge ceiling, proof kernels, reference sources or lockfile. The existing majority default and experimental all-member mode remain selectable. Added executable regression cases for out-of-order proposals/states/votes and exact retransmissions across a closed ceiling, both quorum modes, replay on wake without ticks, bound/overflow, decision precedence, isolation of future proposals from earlier slots and invalid sender/payload rejection. Added a Python aggregation test and explicit summary CSV columns. Applied the formatting-only changes requested by the previous revision's rustfmt CI output in replica.rs and runtime.rs; the earlier all-member revision's Rust test, TCP and Clippy steps and its Verus/Coq workflow passed, but rustfmt failed. These are tests of the actual runtime Orderer, not a new formal refinement theorem. The original V14 verification checkpoint below is historical, not evidence for this revision. The proof workflow now also runs the existing SMT gates on the immediate parent and candidate, recording commit IDs, source digests and solver output; it does not replace the Verus mutation suite. Exact-revision Rust/Verus/SMT CI and CloudLab comparisons are required before claiming validation or a speedup. End-to-end safety/refinement and independent review remain open.

Compare the parent commit with this revision using identical batch-64, 16 lanes, four workers, both quorum modes, 200/1000 ms ticks and four pipeline rounds; then repeat at 16 rounds. Look for retained/replayed counts, overflow, catch-up traffic, replica CPU asymmetry, useful slots/s and tail latency. A healthy run with zero retained messages cannot establish that buffering improved its progress. No claim that the change eliminates genuine recovery or packet-processing costs.

### V14: scalar batch projection and avoidable inline-copy reduction (experimental)

The previous future-message buffering experiment recovered roughly 500K ops/s with four rounds, but the balanced all-member runs remained well below V13's throughput. A diagnostic capacity-64 build processing 64-operation batches averaged 592,576 ops/s (two runs: 728,979 and 456,173), versus 485,036 with capacity 128 (469,330 and 500,742). The small sample and one-second latency stall in the capacity-64 run prevent a reliable effect-size estimate. The remaining peer and ordering CPU cost motivated inspecting the actual conversion path. This revision keeps MAX_BATCH=128, the fixed-size inline representation, complete-payload equality, sender rows, quorum and coin rules, batch identities, recovery and wire protocol unchanged.

**Concrete changes.** The executable ledger now provides scalar request projection and tail-item construction with Verus contracts. The original first-request specification delegates to the same scalar specification (equivalent operation tags, IDs, key/value and canonical zero requirements); the original first-request, singleton-request and command-construction contracts are retained. Building a batch constructs the full inline head once and encodes each tail item directly. Batch projection borrows the command, checks the head, then walks the tail, converting each present item with the scalar helper. It rejects a present entry after any absent entry, invalid tags, and nonzero values on Get/Delete. It retains order and all request IDs, including repeated IDs; it does not reinterpret or deduplicate them. The standalone singleton ledger still rejects nonempty tails. Previously each tail item was represented as a temporary 5,120-byte singleton command and passed through the full singleton-padding check. This removes that source-level O(batch length × MAX_BATCH) padding work; the remaining canonical tail traversal and length calculation are O(MAX_BATCH). The actual compiler's eliminated copies and measured speedup require profiling.

The peer codec still checks the frame bounds, head fields, count, every tail operation and trailing bytes. It now validates the head directly once and uses the same tail walker without allocating a discarded request vector. The wire's contiguous tail is constructed by the reader itself. Legacy client decode returns its already validated head rather than calling the singleton validator again; the proxy and trailing-data checks remain unchanged. Orderer still validates lane/proxy routing, stateless incarnation consistency and payload semantics, materializes a projection when needed, and reuses pending/staged projections only on exact equality. This deliberately preserves independent validation for non-wire inputs (including standalone Engine and local admission), rather than trusting a caller-supplied projection. New and future decisions retain normal validation; an already-installed decision may bypass decoding only when its complete Value exactly equals the validated log entry at that slot. A mismatching stale decision still undergoes validation and fails closed, including malformed payloads. No hash or ID-only equality shortcut.

Batch ID extraction, internal batch projection, orderer validation and value projection now borrow large inline values where ownership is unnecessary. Ordinary real-proxy commands bypass construction/comparison of the reserved idle marker; only the reserved proxy can be idle, and that case still uses the original verified predicate. The consensus core, wire layout, full-value logs, and required ownership transfers still use inline values. This is not a zero-copy design, a reference-counted command migration, or a new global proof.

**Verification and diagnostics.** New tests compare scalar construction/projection with singleton conversion across batch lengths 1, 2, 64 and 128, varied operation tags and extreme IDs/values, repeated IDs, malformed head/tail fields, holes, wire truncation and malformed tail bytes. A stale-decision test checks exact replay, conflicting tail payload and malformed tail payload without weakening error handling. The scalar conversion contracts are exercised by the actual executable helper functions in the existing ledger Verus root; two additional proof-level negative controls reject accepting a noncanonical Get and corrupting the request sequence. Existing mutation controls, including wrong request tag and discarding a singleton tail, remain in place. The original protocol proofs and rule/sender-row/application kernels are not modified. The harness prints cumulative batch_decodes, batch_decode_reuses and decision_decode_skips in the Batch projection table and saves them in CSV; skips include exact empty decisions, so this is not a count of saved nonempty allocations. Counters represent sampled cumulative events, not CPU time. The prior formatting-only revision passed its exact Rust and formal CI; the new revision requires fresh CI. No claim of full codec or runtime refinement, independent review, or performance improvement until measured.

For a matched comparison, use the parent (53a1ae1) and this revision with batch 64, 16 lanes, four workers, four rounds, all-n and 1,000 ms recovery, 250 clients and 1.3M offered ops/s. Compare useful slots/s, peer/ordering CPU, actual batch sizes, decode/reuse counters, future-buffer and recovery traffic, and p99. Then repeat at batch 128 with 500 µs batch formation wait. Keep the actual batch size constant across the source comparison; no dynamic payload representation yet.

### V14 verification

Rust 1.99.1 passed 63 tests in debug and release, rustfmt, and Clippy with warnings denied. The 55 Python tests and the four-trial harness dry run passed. The executable tests exercise partial batches of 65 and 127, a full batch of 128, oversized and truncated frames, the peer version check, a full batch replay, and a timeout flush of a partial batch. Three real localhost TCP replicas accepted 128-operation consensus batches formed from two 64-operation transport groups with the spreader both enabled and disabled. A separate pause/resume test verified one full decision, ordered replies to both connections, and catch-up through its final writes before issuing further work to the lagging replica.

The SMT suite returned all 26 expected results before and after the change. All eight existing Verus proof roots passed with the enlarged command, and all 37 existing proof mutations were rejected. Independent review, end-to-end refinement, and CloudLab throughput and p99 for V14 remain open.

## Experiment without explicit idle proposals

Set `RABIA_IDLE_PROPOSALS=0` on every replica to suppress explicit idle-marker proposals in the partitioned TCP runtime. The default `1` preserves the existing policy. A lane can still join with a real peer proposal, order a ready batch, or install a learned decision. Weak-MVC can still decide `Empty` when real proposals disagree. The idle grace timer is inactive when explicit idle proposals are disabled. The peer handshake checks the proposal mode using a bit in the mode byte. Replicas with different modes reject one another's handshake.

**Progress can halt with every replica healthy.** For example, if lane 2 decides `[A]` while lanes 0 and 1 have no proposals, the global merge waits at slot 0. `[A]` can execute and reply only once decisions fill those earlier slots. The merge stall can exhaust the pipeline window and in-flight client pool. The recovery path can fetch an existing decision, and an unresolved lane still needs a real proposal. The experiment keeps routing, window bounds, and ordered application in place, so it measures that stall as part of the result.

The CloudLab suite holds the spreader on and idle grace at zero. It compares both settings twice, reversing their order in the second pair. It uses 20 lanes, two rounds, 192 connections, batch and group size 64, and 1.3M offered ops/s. Each trial measures one ten-second open-loop phase after the readiness probes. There is no warmup phase because an unfilled slot could block its drain and prevent measurement from starting. At the end of measurement, requests with a timed-out response count as unknown. Latency percentiles cover completed responses. The harness archives the data for both arms and prints the `scp` download command.

```bash
python3 experiments/run.py --replicas 3 --suite experiments/suites/no-idle-proposals.json
```

The `Slot progress` table separates explicit-idle decisions from Weak-MVC empty decisions. `Demand gap` is the distance from the merged prefix to the highest observed nonempty decision, in slots. `Peak buffered` counts decisions buffered at the merger. The table uses replica 0 cumulative counters. Compare these with delivered and completed ops/s, unknown outcomes, and p99. A flat `merged` counter in the raw samples alongside a sustained demand gap shows where the merge stopped advancing.

### No-idle verification

Rust 1.99.1 passed 62 tests in debug and release, rustfmt, and Clippy with warnings denied. The 54 Python tests and the four-trial dry run passed. The tests cover the local and peer idle paths, deferred real join, learned empty decisions, and handshake rejection of mixed settings. `python3 checks/pipeline_smoke.py --no-idle` verified over TCP that a real gap holds later replies until earlier lanes receive real work, with the spreader both enabled and disabled. The existing localhost crash, recovery, and admission checks passed with the default policy. The SMT checks returned all 26 expected results before and after the change, the eight existing Verus proof roots passed, and all 37 proof mutations were rejected. The new liveness trade-off is covered by executable tests. CloudLab performance and end-to-end refinement remain open.

## Idle proposal grace

Set `RABIA_IDLE_GRACE_US` to a duration in microseconds from `0` to `100000`. The default is `0`. A positive value takes effect only with `RABIA_BATCH_SPREADER=1` on the TCP runtime's partitioned consensus path. Use the same value on every replica for an experiment. The peer wire format, readiness quorum, Weak-MVC rules, pipeline window, and application order are unchanged.

When the lane is allowed to start its next slot, it uses the existing proposal selection. If that selection would be an explicit idle marker and the lane already has a staged batch, it arms one monotonic deadline for the slot. Staging can mean that the lane is waiting for receipt acknowledgements, a readiness notice, or the payload for a readiness notice. A real eligible command can start the slot as soon as the lane processes the corresponding event. An incoming idle proposal or another wake cannot reset the deadline. An authenticated learned decision can install immediately and ends the wait for that slot. At deadline service, the lane rechecks its existing selection and can propose idle if it still has no eligible command. A lane with no staged work initially uses the existing idle path immediately. This changes when a local idle proposal can start. Weak-MVC can still return an empty decision.

For example, if lane 3 would propose idle while `[A, B]` is staged, a `50` µs grace starts at that choice. If the lane processes READY 20 µs later, it can propose `[A, B]` then. If READY never arrives and no decision is learned, the lane can propose idle when the timer is serviced. A real command processed after the deadline can still win if the lane has yet to service expiry.

Each lane worker checks deadlines while handling its mailbox and continues serving its other lanes. One sleeping timer thread per replica tracks the earliest deadline per worker and sends a nonblocking wake when due. A full mailbox already gives the worker work on which to check deadlines. The zero setting creates no timer thread. A deadline bounds the intentional hold. OS scheduling, queued work, and existing downstream backpressure can make the observed wait longer. Waiting can reduce idle proposals and help peers choose the same batch. It can also delay the global merge behind an unresolved slot when the staged work remains unavailable. The additional timer and queue checks have a CPU cost.

In the earlier 192-connection spreader runs, 350 of 378 sampled explicit-idle first proposals already had staged work. At 1.3M offered ops/s, the sampled explicit-idle first-proposal share rose from 1.35% to 4.48% with the spreader. That is the workload for the first test. The suite keeps spreading enabled and runs three adjacent control/treatment pairs at `0` and `50` µs, with 20 lanes, two pipeline rounds, batch and group size 64, and ten seconds of measurement per trial. The harness emits one archive and prints the local download command.

```bash
python3 experiments/run.py --replicas 3 --suite experiments/suites/idle-grace.json
```

The `Idle grace` table reports the last sampled cumulative counters summed across replicas. `Real` counts waits that ended with a real local proposal, and `Early real` is the subset handled before the deadline. `Idle` counts waits that ended with a local idle proposal after the deadline. `Learned` counts waits ended by installing a decision. `Wait µs` and `Overrun µs` average across resolved waits, with zero overrun for waits resolved before the deadline. `protocol-samples.csv` retains the raw nanosecond counters. The `Batch spreader` table's `Empty %` is a decided-slot metric. Use `rabia_proposal` samples to measure explicit-idle first proposals. Compare each pair's delivered load, completed throughput, p99, and useful slots per second alongside these counters.

### Idle grace verification

Rust 1.99.1 passed 59 tests in debug and release, the separate release index-growth test, rustfmt, and Clippy with warnings denied. The 52 Python tests and the six-trial harness dry run passed. Deterministic tests cover a cold lane, a ready batch during the grace, a real peer proposal before timer service, repeated wakes, peer idle, and learned decisions. Thread tests exercise deadline delivery to a quiet worker and continued timer delivery when another worker's mailbox is full. Removing the idle hold or the timer wake caused the corresponding regression test to fail. Real localhost TCP checks passed with the default settings and with the spreader and 50 µs grace, including crash and catch-up cases. A separate profiled localhost pair held the spreader enabled in both arms and observed the timer thread and armed waits only in the 50 µs arm.

The SMT checks returned all 26 expected results before and after the change. The eight existing Verus proof roots passed and all 37 proof mutations were rejected. The new scheduling path is covered by executable tests. Independent review, end-to-end refinement, and the CloudLab performance comparison remain open.


## Quorum-ready batch spreader

The TCP runtime can now separate receiving a batch from making it eligible for proposal. Set `RABIA_BATCH_SPREADER=1` on every replica to enable the experiment. Default `0` preserves immediate proposal eligibility as a same-build control. The peer handshake checks the spreader mode. Use the same version and mode on all replicas. Client framing and the submission contract described below apply to both modes.

1. **Store and acknowledge.** The origin creates an immutable batch once and retains it before counting itself. It spreads the full batch using the existing `Request` message. A peer validates and retains a received batch, then responds to the origin with a compact `BatchAck`. Until release, the batch sits in a staging map outside that lane's proposal queue. The origin uses the existing verified sender-indexed receipt row and requires the configured majority of distinct replicas, including itself.
2. **Release and propose.** At quorum, the origin promotes the batch locally and broadcasts `BatchReady`. A peer promotes once it has both the payload and readiness. An authenticated full proposal in the same gated mode also carries evidence of readiness. It supplies the body and can repair a missing `BatchReady`, even when the sender is a different replica from the origin. The proposer itself must have passed the gate. The ready queue keeps the existing batch-key ordering and Weak-MVC continues to compare complete commands. Idle markers and authentic learned decisions follow the existing paths. Installing a learned decision clears its staging and pending entries even if readiness traffic is still in flight.
3. **Repair lost messages.** A `BatchReady` without its payload triggers `BatchFetch` to the announcer. Later attempts rotate through peers **per missing batch**. A holder can return its retained full command even if its own readiness notification was lost. The origin retries spreading unacknowledged batches on the existing recovery tick, and peers repeat compact readiness notices for eligible pending batches. Each lane services at most 32 staged entries and 32 ready entries per tick. Each pass captures an upper key so new arrivals cannot continually prevent wraparound. Staged and ready entries share the existing pending capacity limit. Duplicate ACKs, READYs, and requests do not create extra eligible entries. ACK, READY, and FETCH each have a 27-byte payload containing the complete batch key.

**Example.** Replica 0 receives `[A, B]`. Replica 1 retains the same batch and acknowledges it. Replica 0 now has a quorum of two and announces readiness. If replica 2 receives READY first, it asks for the body and leaves the batch ineligible until the body arrives. If replica 0 crashes after announcing READY, replica 2 can fetch the matching body from replica 1. Once a ready replica proposes, peers can join using the full proposal. A crash before any readiness is released can leave that origin's staged submissions unresolved. They count against the bounded staging capacity and the caller's outcome remains unknown. Other batches can become ready and proceed even if an unresolved batch has a lower key.

**Trade-offs.** Readiness gives batches time to reach a quorum, which can improve first-proposal agreement. READY delivery can still differ across replicas, and a new low-key batch can still become eligible at just one replica before a slot starts. The origin pays a quorum acknowledgment round before first eligibility, and ACK/READY/FETCH add peer work. Spreading can overlap across batches, including while consensus is running. The experiment leaves payloads inline throughout consensus to preserve its existing recovery path. The crash-stop, trusted peer transport model also still applies. The receive quorum establishes in-memory availability under that model and provides no durable storage guarantee. Scope is the TCP runtime; the standalone Engine stays on its original path.

Use the same-build A/B suite on node4. It tests both modes at 1.2M and 1.3M offered ops/s, with 20 lanes, two rounds, 192 connections, and two repeats per cell. The harness emits one archive and includes the mode in its report and CSV.

```bash
python3 experiments/run.py --replicas 3 --suite experiments/suites/batch-spreader.json
```

Compare delivered load, nonempty slots/s, completed throughput, and p99. The stdout and CSV summaries include the empty share, peak staged backlog, and spreader counters. `protocol-samples.csv` contains staged backlog, distinct remote ACKs counted at the origin, origin releases, and payload fetch attempts. In profiled trials, divide the time-window delta of `spreader_ready_ns` by the delta of `spreader_released` for mean local stage-to-release time. The raw replica logs record the first proposal and merged outcome on the same deterministic sample of about one in 256 global slots. Compare matching slot IDs across replicas. A replica that learns a decision without proposing has a decision sample and no proposal sample for that slot. Sampling adds work to the profiled path, so use the same setting in both arms.

### Spreader verification

Rust 1.99.1 passed 52 tests in both debug and release, rustfmt, and Clippy with warnings denied. The 50 Python tests passed, including an eight-trial harness dry run. Real localhost TCP runs exercised mode 0 and mode 1 with three and five replicas, batching, admission, one crash, and pause/resume catch-up. The profile checks observed spreader counters and both proposal and decision samples. Deterministic tests cover distinct ACKs, READY before data, loss of the origin mid-dissemination, one-member quorum, a lower unready key, bounded retry pagination, stale messages after installation, and malformed compact frames. Three intentionally broken runtime copies failed tests for early release, bypassed eligibility, and stalled repair rotation.

The SMT checks returned all 26 expected results before and after the change. The eight existing Verus proof roots and all 37 existing Verus mutation controls passed. The spreader uses the existing verified sender receipt implementation. The readiness protocol, codec, and distributed progress are exercised by tests. A full refinement of the spreader and CloudLab throughput measurements remain open.

## Stateless client submissions

A client sends an operation and learns the outcome from its reply. A successful reply follows consensus and ordered local KV execution. A timeout or disconnect leaves the outcome unknown. Resubmitting is a fresh operation, even if the bytes are identical, and both submissions can take effect. Automatic retries remain disabled in the harness. An explicit pre-admission overload response means the entire transport group was rejected before entering the router and may be retried. The TCP runtime stays in-memory and crash-stop. Start a fresh cluster after shutdown. A new process incarnation separates identifiers across process lifetimes but provides no state recovery or permission to rejoin a live cluster after losing state.

- **Wire and identity.** A native client frame carries the operation, key, and value in a 14-byte payload. Transport groups and ordered responses use the existing framing. The server still accepts legacy 40-byte request frames and ignores their client and sequence fields. The CLI and workload generator send the compact format. The router assigns a batch ID `(origin replica, 128-bit process incarnation, batch sequence)`. The incarnation is sampled once from the OS random source per process, and the router increments the sequence once per batch with overflow checking. The operation offset identifies the reply within the batch. Peer protocol `RB07` introduced use of the two existing inline identity fields to carry the incarnation, repeated in the tail for compatibility with the inline representation. This preserves the peer frame sizes and the complete command compared by Weak-MVC. All replicas in a cluster must use the same protocol version.
- **Ordering and retirement.** The lane still validates command identity against its bounded registry. Installing a nonempty decision marks that exact batch as installed and removes its pending entry by key. A later announcement of that batch cannot make it pending again. Unrelated pending batches are untouched. The TCP runtime does no per-request ordered-ID insertion or overlap scan. The standalone `Engine` retains its original logical-request contract for the existing reference tests and callers.
- **Global apply and replies.** The router queues waiter registration before publishing the batch to the lane. The merger supplies the full batch identity and validated operations in contiguous global slot order. Apply records the first occurrence of each batch and executes its operations in offset order through the shared KV storage kernel. A repeated decision advances the application cursor without another execution or reply. Only the originating replica with the matching incarnation publishes response vectors. The reply thread looks up the batch and delivers by offset. If a receiver has closed, sending its result has no effect. A transport group can span batches, but the connection writes replies in its original request order. Admission credits remain reserved until the group's committed results have been handled, including when a client disconnects.
- **Trade-offs.** The apply path keeps one identity per applied batch, bounded by the lifetime slot limit, and no permanent per-operation response history. The lane still retains command identities for detecting conflicting content and serving the existing recovery path. Ordered application needs batch replay protection even with stateless clients because replicas can learn the same immutable batch in more than one slot. The router and application share one bounded reply mailbox. Slow reply handling can still propagate backpressure. At-most-once semantics across independent client submissions would require a separate logical operation identifier and result-retention contract.

**Example.** A client sends `PUT(x, 7)` and disconnects. Its submission is in batch `(replica 0, epoch 1, sequence 8)`. It reconnects to replica 1 and sends the same bytes. That creates a new submission and may execute again. A later consensus slot carrying the original batch again advances the merged application slot without a second write from that batch. The original result can never satisfy the reconnect's waiter.

`batch_replays` in the replica stats and `protocol-samples.csv` counts globally applied slots skipped as batch replays. `pending_batches_examined` is zero for the stateless TCP path. Compare those with completed throughput, p99, and the `register`, `apply`, and `reply` handoffs. The `register` handoff for this revision measures router-to-reply registration, so it has a different endpoint from V9's router-to-apply registration.

### Verification of stateless submissions

- Rust 1.99.1 passes `cargo test --locked` and `cargo test --locked --release` with 45 passing tests in each mode. The existing ignored request-index growth test also passes when run explicitly. `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings` pass. The regression tests cover exact-key retirement, late replies, fresh retries, old incarnations, a repeated batch in a later slot, response ordering, and admission credits held after a disconnect. Three executable negative controls fail when replay suppression, incarnation matching, or exact retirement is deliberately broken.
- `python3 -m unittest discover -s tests/python -v` passes 48 tests. The real localhost process checks cover three and five replicas, persistent 64-operation groups, overload without partial acceptance, a replica crash, and pause/resume catch-up. The TCP test checks a concurrent same-key history against a sequential KV model. Both open-loop modes and the profiled workload pass on localhost. The profile smoke check observes zero retirement scan entries.
- `bash checks/run_smt.sh` returns all 26 expected results both before and after the change. Verus `0.2026.10.18.7d82994` passes the eight existing proof roots and rejects all 37 existing proof mutations. The shared KV operation helper is verified against the sequential KV specification. Runtime batch-identity routing, reply-channel ordering, and replay handling are covered by executable tests. Full distributed refinement and CloudLab throughput for this revision remain open.

## V9 request admission and batching, historical

- **Admission precedes consensus.** After decoding a complete client group, the receiving replica reserves one bounded ingress queue entry and operation credits for the entire group. If either resource is full, it returns one group-level overload frame (payload byte `0x03`) and submits none of that attempt's operations. The connection stays usable. Existing success and ID-conflict frames keep their encoding. Older clients need an update to recognize overload. The Rust CLI reports it as a retryable I/O error.
- **Work and replies have separate lifetimes.** The router queues an application cache check before submitting the batch. The reply worker owns the pending replies. Each admitted group holds its credits until the reply worker processes the local applied or cached result for every operation ID. On response timeout or socket failure, reply maintenance detaches the pending reply senders. Operations already admitted can still apply. A TCP write-half close still allows replies. Retry unknown outcomes with the same operation IDs and payloads. The result cache remains in memory across requests and provides the existing crash-stop retry behavior.
- **The router forms batches across connections.** With a positive wait, the router gathers requests up to the configured consensus batch size and flushes when full or when the first request in the buffer reaches its wait deadline. The timer runs on a monotonic clock. The deadline covers time in the router's batch buffer. Ingress queueing, OS scheduling, Tokio timer granularity, and downstream backpressure can add delay. With a wait of zero the router splits and submits each incoming group immediately, providing a baseline for the experiment. Consensus sees the same RB06 immutable commands, each with up to 64 operations. A transport group can span multiple decisions, and replies still follow the group's original request order.
- **The server bounds connections and outstanding work independently.** Each TCP connection processes one group at a time, with at most 64 operations and one group of buffered replies. Decided operations are applied even if nobody is waiting for a reply. Client socket writes run on the client I/O runtime. The existing bounded lane, peer and apply queues still govern their respective stages.

| Server setting | Range and default | Meaning |
|---|---|---|
| `RABIA_ADMISSION_OPERATIONS` | 1–262,144, default 32,768 | Per-replica operation credits. A group reserves all its credits at once. |
| `RABIA_CLIENT_CONNECTIONS` | 1–262,144, default 4,096 | Per-replica concurrent TCP connection limit. Excess connections close before request processing. |
| `RABIA_BATCH_WAIT_US` | 0–100,000, default 0 | Target wait in microseconds for the oldest buffered request. Zero preserves immediate flush. |
| `RABIA_CONSENSUS_BATCH` | 1–64, default 1 | Maximum operations per consensus slot. |

### V9 open-loop batching experiment

Run from the checkout on node4.

```bash
git fetch origin
git switch dev/v9-admission-batching
git pull --ff-only
python3 experiments/run.py --replicas 3 --suite experiments/suites/open-batching.json
```

The suite sends single operations on 384 connections with four consensus workers and 32 lanes. It runs each of 10k, 40k, 100k and 300k scheduled operations per second once at immediate flush and once at a 1 ms batching deadline. Compare the two wait settings at the same scheduled and achieved send rates. A configured rate is a workload target. The Python event loop, OS timers and available connections determine how many operations reach the socket.

The scheduler assigns work to replica destinations independently of replies. It skips scheduled sends when that destination has no idle connection or when the send opportunity expires. There is at most one RPC per connection and no unbounded client queue or automatic retry. `Sent` counts writes offered to the local TCP stack during the window. `Unsent` includes missed opportunities and connection errors before a write. `Rejected` counts explicit pre-admission replies. `Unknown` counts sent operations without a confirmed result after timeout or transport failure. On-time successful replies determine throughput, and later successful replies are counted as late. For open-loop runs, latency starts at the scheduled send time. Closed-loop runs still measure from actual send time.

The harness prints client accounting and sampled batch occupancy, full batch share, oldest-request delay, reserved operation credits, lane pending batches and merge-to-apply lag. The report shows backlog peaks across available samples, and the CSV also preserves the last samples. These sample windows include startup and drain and can miss changes between samples. The controller writes the CSV and raw logs, packages the archive, and prints a local download command. The previous 4,096-operation harness precheck was removed so experiments can measure overload directly. Use the suite's `admission_operations` and `client_connections` settings to change the server limits.

Verification covers whole-group rejection, cancellation, partial batches at a deadline, batching across groups, retry results after failure, and fixed-rate TCP load. Formal checks cover the existing consensus, equality and application contracts. Admission, timer scheduling and TCP behavior have runtime tests.


### V9 grouped open-loop throughput sweep

Use the `dev/v9-open-throughput` branch on node4.

```bash
git fetch origin
git switch dev/v9-open-throughput
git pull --ff-only
python3 experiments/run.py --replicas 3 --suite experiments/suites/open-throughput.json
```

This sweep uses **64 operations per TCP group**, **384 connections**, **two generator processes per client host**, **four consensus workers**, and **32 lanes**. It compares consensus batch caps of 32 and 64 at 200k, 260k, 320k, 400k and 500k **offered operations per second**. The router uses immediate flush for the throughput sweep. Transport group 1 remains available for the server-side batching experiment.

The open-loop scheduler paces groups by the operation rate. A full group of 64 contributes 64 operations. The final group on each process can be shorter to preserve the exact scheduled total. The process writes one contiguous buffer per group. A group-wide overload reply rejects every operation in that group. On a transport failure, completed prefix replies retain their results and only the unanswered suffix is unknown.

The configured `client_cores` allocates physical cores per client host. Each generator process runs on its own assigned core, uses a disjoint client-ID range and receives a share of the exact host rate. All processes use the same start epoch. The controller gets one result per host with pooled latency counts and per-process CPU usage. Use `--client-cores 1` to isolate generator scaling or when the reservation has one available core per client host.

`Pool missed` counts operations skipped when the scheduled target has no idle connection. `Pacing missed` counts operations skipped after their send opportunity expires. `Pre-send failed` counts operations that could not be written. The three counts sum to `Unsent`. The default send lateness allowance is 5 ms (`send_lag_us`). Expired opportunities are skipped in bulk to prevent catch-up bursts from carrying seconds of stale work. The driver checks expiry before writing. OS scheduling can add lag across that check and the write. Latency for successful operations still starts at the originally scheduled group time.

Read `Sent` and `Sent groups/s` alongside throughput and p99. If the achieved send rate falls short, check pool misses, pacing misses and the busiest generator core. Replica admission rejections and sampled backlog peaks help identify load that reached the server. The harness prints the normal download command after the sweep.

### Replica profile at the throughput ceiling

From the checkout on node4, run the same 600k offered configuration that delivered about 500k ops/s with 384 connections.

```bash
git fetch origin
git switch dev/v9-profile
git pull --ff-only
python3 experiments/run.py --replicas 3 --suite experiments/suites/replica-profile.json
```

The suite runs one five-second measurement with three replicas, four physical cores per replica, 32 lanes, four consensus workers, batch and transport group size 64, immediate flush, and four generator cores per client host. The suite enables profiling. Pass `--profile` to instrument a different suite. Standard runs leave profiling off.

The Linux sampler reads per-thread CPU and scheduler counters from `/proc` every 100 ms during the scheduled window. It uses a spare physical core when available and reports its own CPU usage. Replica and client CPU allocations stay fixed. CPU percentages use one logical CPU as 100%. Runnable wait is time eligible to run while awaiting a CPU. A dash indicates unavailable scheduler accounting. The trial manifest records clock offset bounds for replicas and clients, and the per-replica coverage CSV records sample count, span and start/end lateness.

The runtime timestamps six handoffs. Admission to router and router to application cache check count transport groups. Router to lane counts local consensus proposals. Lane to merger and merger to application count decisions, including empty slots. Application to reply dispatch counts groups with cache observations and nonempty applied batches. A handoff starts immediately before the sender publishes or attempts to send and ends when the consumer receives the work. The time includes queueing, any blocking send time, and receiver scheduling. A separate sampled peak shows pending lane batches and merged slots awaiting application. Queue means use cumulative counter deltas between the first and last in-window stats samples. The report shows that interval, and the CSV includes observation counts. Counts and durations are read asynchronously and can straddle a sampling boundary.

The controller prints thread CPU, runnable wait, mean handoff delay, and backlog with the normal client metrics. It includes `profile.txt`, the thread, coverage and queue CSVs, and raw per-replica JSONL in the usual results archive and prints the local download command. Timing and sampling add measurement overhead. Use the profiled throughput to check for perturbation and the ordinary benchmark for throughput comparisons.

### Request-ID index growth

CloudLab profiles showed synchronized apply stalls around 1.835 million and 3.670 million executed requests, consistent with growth of the request-ID hash table. The application now indexes the same packed 128-bit IDs with a `BTreeMap<u128, usize>`. Insertions split or allocate nodes along a tree path and avoid rehashing the full index. Lookups and inserts take logarithmic time. The execution history and cached responses remain in the existing append-only vector, which can still reallocate as it grows.

The same `Machine` source is compiled by Cargo and checked by Verus. Its map-to-history invariant and exact retry and conflict semantics continue to use the standard Verus collection contracts. A targeted release test applies four million distinct requests in groups of 64, checks retries and conflicts across both former hash-table growth points, and prints elapsed and slowest-group times without a timing cutoff.

```bash
cargo test --locked --release --test kv request_index_across_observed_growth_points -- --ignored --nocapture
```

### V9 reply dispatch and the apply bottleneck, historical

The pre-split CloudLab sweep on revision `4a3f03d` completed all 76 planned ten-second trials after one management SSH retry. The baseline used three replicas, 32 lanes, four consensus workers, 64-operation consensus batches and transport groups, and immediate flush. At 1M offered ops/s, the six-core, two-peer-worker configuration with 384 connections averaged 816.7k completed ops/s. At eight replica cores and three peer workers, reducing connections from 384 to 256 lifted mean throughput from 802.3k to 845.8k ops/s and moved the two p99 readings from 36.00–36.97 ms to 23.02–24.21 ms.

The eight-core, three-peer-worker control with 384 connections averaged 5.89 cores busy per replica, with 95% of one core spent on the apply thread. Six generator cores per host left the busiest generator core at about 62%. Each run averaged 1.95M missed sends due to occupied connections and 443 due to pacing. A larger apply mailbox raised mean apply handoff time from 2.45 to 4.37 ms at this offered rate. The on-time histograms across the sweep contained zero responses at or above 200 ms. These runs point to the apply path as the next constraint after replacing the hash index.

- The apply thread owns the ordered KV machine and its result cache. It forwards a cache observation for every admitted request and publishes the decoded requests and computed results for each nonempty applied batch.
- One bounded FIFO connects apply to `rabia-reply`. It has its own `RABIA_APP_WINDOW` entries, in addition to the apply mailbox. If reply dispatch falls behind, the FIFO backpressures apply. Empty slots advance the application cursor directly.
- `rabia-reply` owns the waiter map, cancellation sweeps, and oneshot delivery. The apply thread checks cached results when processing registrations. A cache miss reaches reply dispatch before the first applied result for that ID, because both messages come from the same producer. Dispatch uses that first result for exact requests and returns `IdConflict` to waiters with a different operation. Cached retries keep their original results. A canceled waiter retains admission credit until its result is processed. The client I/O runtime encodes responses and writes each transport group in request order.
- Profiling records `rabia-reply` thread CPU and the `reply` handoff in stdout and the archive. Compare these with `rabia-apply` CPU, the apply handoff, actual send rate, completions, and p99. The new queue adds a scheduling hop. A matched CloudLab run is needed to measure throughput and latency.

The delayed-dispatch regression exercises registration before and after a decision, a conflicting duplicate in the same batch, admission credit ownership, and empty-slot progress while dispatch is paused. The real TCP profile smoke test checks that every replica reports the reply thread and handoff. The Verus gates cover the same ordered KV execution contract. The runtime FIFO composition is exercised by tests.

### Throughput ceiling sweep

Run `python3 experiments/ceiling_sweep.py` on node4. The harness accepts open-loop rates through 1.3M offered ops/s. The sweep records two repetitions per setting with three replicas, 32 lanes, four consensus workers, 64-operation consensus and transport batches, and six generator cores per client host.

1. Measure 1.00M, 1.05M, 1.10M, 1.20M, and 1.30M offered with eight replica cores, three peer workers, and 256 connections. Select the first offered rate where both repetitions complete below 98% of the target, plus the next fully measured rate when available. If every measured pair sustains 98%, use the highest measured rate.
2. Cross eight and ten replica cores with three and four peer workers at the selected rates. Choose the highest mean completed throughput at the higher selected rate among configurations with two successful repetitions. Use mean p99 as a tie-breaker.
3. Compare 192, 256, and 320 connections on that core and peer configuration at the selected rates. Apply the same ranking.
4. Repeat the winning configuration at the higher selected rate for up to 25 seconds per trial. The runner projects the slot count from the short trials and limits the window to leave headroom below the runtime's one-million-slot lifetime limit.

The suite schedules up to 40 trials. Use `--dry-run` to preview a full plan with illustrative follow-up choices. Each completed arm retains its finalized archive. The runner prints one final download command for a bundle containing all those archives, the suites and arm logs, and a combined trial CSV. If cleanup or a sweep-wide timing check stops the run, the bundle preserves the arms already collected and the controller logs.

### V9 decode reuse in consensus lanes and apply, historical

The ceiling sweep on `0df9a84` concentrated about 77% of per-replica CPU in consensus lanes and peer I/O. With 256 connections, increasing offered load from 1.00M to 1.30M ops/s raised the median lane backlog from 48 to 145 batches while the median merged-to-applied lag moved from 8 to 9 slots. The eight-core, three-peer-worker setup sustained 1.093M completed ops/s with 192 connections in two 25-second runs. The pre-change lane cost was about 2.82 CPU µs per executed operation in those long runs. These measurements motivate reducing work per lane event. They measure thread CPU and backlog, while function-level cost and post-change CloudLab throughput remain to be measured.

- A pending batch owns an immutable decoded request view alongside its original command. Reuse requires equality of the complete command, including the payload. If the key matches and the content differs, validation still runs and the existing order registry checks for conflicting reuse. A current peer proposal or immediately installed peer decision shares its validation with its consumer.
- Installing a real decision uses one request view for registration, counters, and ordered-ID insertion. Retirement scans each pending batch's stored request IDs directly. A candidate is removed when it intersects the decided IDs and every ID in the candidate is now ordered. The scan still visits the bounded pending map. The long-lived known-command registry and the far-future recovery store carry the original commands. A future decision drained after its live decoded view is unavailable is validated again at installation.
- The local order effect carries the original decided value and the decoded view. The verified merge window selects the next exact slot, and a same-capacity sidecar checks the absolute slot tag before handing the view to application. Ordered KV execution and reply dispatch share that view through the bounded queues. Empty and system idle slots carry an empty view without a request allocation. The synchronous engine also uses the supplied view with its exact decided value.
- Consensus, decision broadcasts, and recovery carry the original complete command. The ordered application receives every request in the agreed order and uses the result cache to resolve replays. The lane's ordered-ID set is used for pending retirement. The application cache determines replies and records first execution.

**Example.** A lane has pending batches `[A]`, `[A, B]`, and `[D]` when it installs `[A, C]`. It marks A and C ordered, retires `[A]`, and keeps `[A, B]` for B and `[D]` for D. If `[A, B]` is later decided, the application uses the cached result for A and executes B. If that entry for A carries a different operation, its response is `IdConflict`. The view preserves both occurrences and their order, including repeated IDs within one decided batch.

`node.log` and `protocol-samples.csv` report cumulative per-replica `batch_decodes` for full real-command decodes, `batch_decode_reuses` for exact pending-view hits, and `pending_batches_examined` for entries visited by retirement. Use measurement-window deltas alongside lane CPU per executed operation, completed throughput, and latency. The focused tests cover overlap, unrelated pending work, malformed or conflicting reuse, future-decision recovery, and the decoded merge sidecar across a gap and wrap. The existing Verus checks cover ordered KV execution and the value reorder window. The runtime pairing between a value and its decoded view is exercised by tests.

## Scope

- Static odd n=2f+1, q=f+1, crash-stop, one active Weak-MVC instance per lane, immutable batches of 1–64 requests per nonempty proposal, all reads ordered.
- Full inline value-carrying commands (client ID, sequence, proxy sequence, proxy ID, operation, u32 key, u64 value). The singleton request body is 39 bytes before framing; RB04 peer batches add a count and 29 bytes per additional request. No payload hashes or FINDRETURNVALUE. Larger payloads amplify communication; compact IDs require separate identity and availability proof.
- Persistent TCP/Tokio on a private, trusted experiment network; no cryptographic peer or client authentication. Never expose to untrusted networks. A cluster ID, common coin seed, membership size, sender, recipient and configured source IP are checked at handshake; these checks do not establish authentication against malicious peers.
- No disk durability, restarting crashed replicas, snapshots or reconfiguration. One new cluster identity per fresh deployment. No probabilistic liveness claim.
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
target/release/rabia-cli 127.0.0.1:8000 put 42 100
target/release/rabia-cli 127.0.0.1:8001 get 42
target/release/rabia-cli 127.0.0.1:8002 delete 42
target/release/rabia-cli 127.0.0.1:8001 put 42 100
target/release/rabia-cli 127.0.0.1:8002 get 42
```

Expected outputs in order are `none`, `100`, `100`, `none`, and `100`. PUT and DELETE return the previous value. GET returns the current value. The second PUT is a fresh submission and writes the value again. After one server crashes, continue with the remaining quorum. A process that has lost its volatile state must stay out of the running cluster.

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

The executable [bench-rabia-parallel.sh](bench-rabia-parallel.sh) (V5 defaults to one lane; the V5 sweep wrapper is described below) builds the release server, starts real localhost replica processes, drives the binary client protocol, records raw samples and terminates processes after each trial. Linux, Bash, Python >=3.11, taskset and lscpu are required. Cargo uses the committed lockfile.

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

These results precede the parallel-runtime change. They are user-provided terminal output, not CI measurements. Exact hardware details/raw CSV and exact run revisions were not supplied in the conversation; branch labels identify the experiment families, not certified commit pins. Do not treat the microbenchmark as distributed throughput or infer a bottleneck from throughput alone. The V4 parallel-runtime measurements appear below; no V5 performance measurements yet.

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

User-reported three-replica results: 32 clients, transport group 32, up to 1,024 in flight; all five trials succeeded for each batch size. These measurements precede V5. Exact raw CSV and run commit were not supplied.

| Consensus batch | Median ops/s | p50 ms | p99 ms | Mean occupancy | Sampled empty % | Sampled local fast % |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1120.00 | 908.827 | 1002.983 | 1.00 | 0.02 | 100.00 |
| 4 | 7353.60 | 136.360 | 200.806 | 4.00 | 0.01 | 100.00 |
| 8 | 6489.60 | 155.518 | 215.275 | 8.00 | 0.21 | 100.00 |
| 16 | 6624.00 | 152.631 | 209.186 | 16.00 | 1.56 | 99.46 |
| 32 | 6758.40 | 147.256 | 217.446 | 32.00 | 0.33 | 99.72 |

The singleton case regressed and batch 4 improved approximately 2.03x over the preceding single-core implementation; these are different CPU allocations. No unique bottleneck attribution. The application cache still scans history and client transport groups still buffer replies.

## V5 partitioned consensus pipeline

The router assigns each immutable batch to lane (proxy_sequence + proxy_id) mod P. Each lane owns a separate priority queue, lane-local ordered-ID index, one Weak-MVC instance, deferred messages and lane log. There is no shared PQ, reservation, migration or inter-lane mutable consensus state. Lane l, round k maps to global slot kP+l. Peer frames carry global slots, routing translates to lane-local slots, and RB05 handshake checks the configured lane count. All replicas must use the same lane count and protocol version; consensus worker count is local and may differ.

```text
client I/O -> admission/router -> lane worker 0: PQ0, PQW, ...
                         |-----> lane worker 1: PQ1, PQ(W+1), ...
peer I/O <-------------->|                |
                                         v
                              bounded global merger
                                         |
                                         v
                               ordered application -> client replies
```

There are P logical lanes, W consensus workers (lane l is exclusively owned by worker l mod W), a router, a merger, an application thread and separate client/peer I/O runtimes. P and W are independent; the first experiment can keep W=1 to isolate communication overlap. The merger has a fixed-capacity tagged ring of P * R global slots, anchored to the next contiguous merged slot. At V5, a worker could start/learn only within its observed window ceiling; messages beyond that ceiling were discarded and recovered by tick replay/catch-up. V7 retained future decisions; the V14 experimental receive buffer described above additionally retains bounded future consensus messages without advancing the execution ceiling. Only contiguous decisions are sent to the verified application cursor. No speculative application or unilateral slot skipping. Backpressure on the application queue bounds merger progress. The window limits outstanding decided/active slots, not all pending client queues or total retained history.

**Idle lane rule (new protocol decision):** a locally observed genuine nonempty decision at global slot s raises the demand watermark to s+1. An otherwise idle lane may propose a canonical system no-op for a missing slot below demand; genuine received proposals also permit joining. The reserved proxy ID is outside the set of actual replicas, and the command is lane-specific. It participates in unchanged Weak-MVC proposal/state/vote rules, can lose to a real command or forfeit, and is normalized to an empty application slot only after a decision. No-op decisions themselves do not raise demand, so quiescence does not generate an infinite stream of empty slots. This is not a liveness proof; a slow head, lossy traffic, deterministic common coin, overload and idle/no-op disagreements may delay progress. Retries through different proxies can cross lanes; application dedup is global and authoritative. The lane-local index does not certify globally unique IDs. The same first execution in global log order determines the result.

```bash
git fetch origin
git switch dev/v5-partitioned-pipeline
git pull --ff-only
PIPELINE_LANES="1 2 4 8 16 32" CONSENSUS_WORKERS=1 \
CONSENSUS_BATCHES="1 4 8" REPLICAS=3 CORES_PER_REPLICA=4 \
./bench-rabia-pipeline.sh
```

To isolate physical worker parallelism, use PIPELINE_LANES=8 CONSENSUS_WORKERS="1 2 4" and the same fixed CPU allocation. V5 has extra router and merger threads compared with V4: a nominal one-worker/one-client-worker/one-peer-worker configuration uses six active ownership/execution domains per replica. Four cores per process oversubscribes those threads; on a 16-core machine the three-replica four-core experiment plus one client core still fits. Use more cores or multiple physical machines when available. The launcher reports per-configuration raw CSV and logs. RABIA_PIPELINE_ROUNDS (default 2, range 1–64) sets the reorder window in rounds. RABIA_PIPELINE_LANES (1–64) and RABIA_CONSENSUS_WORKERS (1..P) may also be set directly with bench-rabia-parallel.sh. V5 one-lane control has router/merger overhead, so compare within V5 and against preserved V4 separately.

Counters include merged prefix, buffered decisions and peak, out-of-order arrivals, idle no-op slots, and application lag = merged - applied. Lane counters are cumulative snapshots taken asynchronously; installed is their sum within R0, not a precise simultaneous count, and new_requests sums lane-local IDs (not globally unique). The global executed count is authoritative. The historical "outbound queue drops" label includes inbound routing queue drops on V5. No performance result for V5 yet.

Verification scope: routing arithmetic and the actual bounded merge-buffer implementation are new proof targets; per-slot exact payload equality, application cursor and ordered execution proofs are retained. The global lane/refinement, authentic no-op demand and decision provenance, routing adapter, channel composition, full codec, response routing and end-to-end linearizability remain open; tests do not substitute for these proofs. No shared reservation mechanism or cross-lane queue transfer. No liveness claim.

### V5 verification checkpoint (2026-12-13)

Both [Rust CI](https://github.com/ltseng3/rabia-rs/actions/runs/49175278305) and [Verus + Coq CI](https://github.com/ltseng3/rabia-rs/actions/runs/49175278315) passed at exact code revision [7b3535e9](https://github.com/ltseng3/rabia-rs/tree/7b3535e9e3022b0c7d46448dcebc45d44bdb10e2). 28 Rust tests passed in debug and release; rustfmt, Clippy with warnings denied, and Bash/embedded Python syntax checks passed. Existing three-process TCP tests pass with one lane; four lanes/one worker and four lanes/two workers also pass real process regressions. The targeted pipeline smoke verifies a first request in lane 2 with earlier idle lanes, two genuine idle no-op decisions, quiescence across consecutive samples, and cross-lane retries after a replica crash. It is a test, not a liveness proof.

| Verus target | Verified items | Errors |
|---|---:|---:|
| Abstract original/operational/value-carrying roots | 31 / 51 / 63 | 0 |
| Executable rules | 28 | 0 |
| Sender row | 7 | 0 |
| Sequential KV | 23 | 0 |
| Combined ledger + pipeline | 83 | 0 |
| Combined batch application | 30 | 0 |

The combined ledger root adds 14 verified items relative to V4. Counts overlap. The actual pipeline implementation proves partition formula and bounds, split quotient/remainder and reconstruction, checked join with overflow rejection, exact recognition and normalization of reserved idle commands, preservation of the tagged ring invariant (occupied cells inside the current global window with matching modulo index), no overwrites of occupied cells, and extraction only of the exact next global slot, advancing by one. Unsuccessful extraction preserves cursor and contents. These contracts are local; the actual runtime must establish their preconditions and authentic decision inputs. There are no new custom assumptions or trusted project proof bodies in the checked code. The three abstract consensus files and src/rules.rs, src/replica.rs and src/batch_apply.rs are byte-identical to the V4 baseline.

All 27/27 proof mutation controls were rejected with substantive Verus errors. The four new V5 controls omit the proxy offset from partitioning, skip a gap, advance the merger cursor twice, and remove the window bound. See checks/check_verus_mutations.py. The original Coq reproduction passes; Ivy/Veil reruns remain outstanding.

Open: global trace refinement of each actual Replica and lane Orderer; request origin and pending conservation; correct lane and slot routing, watermarks and bounded admission under asynchronous workers; authenticity and progress of demand-driven no-ops; agreement of the globally merged prefix; channel and response composition; full codec proof and client-visible linearizability. Current FIFO/atomic/channel and network contracts are trusted, and deterministic coin, loss/replay, slow head and resource limits mean no probabilistic progress claim. No independent autonomous review or CloudLab performance validation was performed here.

## V6 indexed application and direct peer I/O

Branch: dev/v6-indexed-io. Baseline: dev/v5-partitioned-pipeline. The user reported an ongoing V5 experiment plateau around 6,800 ops/s; no completed V5 table or definitive profiling evidence was supplied. V6 implements the requested engineering improvements independently of bottleneck attribution.

- The actual sequential Machine retains its execution-order history, and now indexes it with HashMap<u128, usize>. The key packs both 64-bit ID fields exactly; no hash digest is used as the identity. Verus proves packing injectivity, bidirectional map/history correspondence, lookup soundness/completeness and preservation of the existing Machine contracts, including exact cached replies, conflicting-ID rejection and no repeat application. Standard vstd HashMap semantics for primitive keys and the default hasher are trusted library contracts. Expected constant-time request lookup (not a machine-checked complexity theorem); O(H) index memory, no eviction. The distinct-key Store still scans keys; this is separate from the removed executed-request-history scan.
- Handshake-validated peer readers route decoded messages directly to the owning lane worker using the existing partition/slot mapping. They no longer send peer data through the client admission router. Bounded ingress drops retain the previous counted loss/replay semantics. Client admission and ticks retain the router.
- One outbound dispatcher task and bounded queue per consensus worker, scheduled on the peer I/O runtime. Same-lane dispatch remains FIFO; cross-lane interleaving is allowed. Each broadcast is encoded/framed once and shared through immutable Arc byte buffers. Direct framing avoids the intermediate payload vector copy. Boxed lane events and outbound messages reduce channel entry size and large inline moves but add allocation; no claim of zero-copy. Fixed-capacity Copy values in Weak-MVC and the merger are unchanged.
- Buffered receive paths (32 KiB peer, 8 KiB client), reusable per-connection frame buffers, and a reusable peer write coalescing buffer. The default RABIA_PEER_BATCH is now 16, still configurable 1–64, without deliberate batching delay. Client and RB05 peer wire formats are unchanged. The response group-completion barrier remains.

Test on CloudLab:

```bash
git fetch origin
git switch dev/v7-sparse-recovery
git pull --ff-only
REPLICAS=3 CORES_PER_REPLICA=4 PIPELINE_LANES="1 2 4 8 16 32" \
CONSENSUS_WORKERS=1 CONSENSUS_BATCHES="1 4 8" BATCHES=32 CLIENTS=32 \
TRIALS=5 ./bench-rabia-pipeline.sh
```

For a same-settings comparison against V5, set RABIA_PEER_BATCH=1 explicitly; use 16 for the new default. To exercise parallel outbound dispatch, set PIPELINE_LANES=8 CONSENSUS_WORKERS="1 2 4" and RABIA_PEER_WORKERS=2, controlling CPU allocation. The four-core setup oversubscribes multiple worker configurations. The user's subsequent single-machine V6 measurements are recorded below; the multi-machine harness has not been run on CloudLab.

### V6 verification checkpoint (2026-12-13)

Exact checked code revision [1c9f3efc](https://github.com/ltseng3/rabia-rs/tree/1c9f3efcb139e3872f6357267aaf0e01e303594d): [Rust CI](https://github.com/ltseng3/rabia-rs/actions/runs/49178172097) and [formal proof CI](https://github.com/ltseng3/rabia-rs/actions/runs/49178172060) both passed. 30 Rust tests in debug and release, real TCP regressions (including four lanes and multiple workers, crash, retries and idle gap/quiescence), script syntax, rustfmt and Clippy all passed. New tests exercise 4,096 sparse/extreme IDs and replay/conflict results, and direct framed encoding with the existing codec. All 30 proof mutations were rejected, including wrong index position, omitted index insertion, and aliased packed request identity.

| Proof target | Verified | Errors |
|---|---:|---:|
| Sequential indexed KV | 26 | 0 |
| Combined ledger/pipeline | 86 | 0 |
| Combined batch application | 33 | 0 |
| Abstract original/operational/value-carrying roots | 31 / 51 / 63 | 0 |
| Executable rules | 28 | 0 |
| Sender row | 7 | 0 |

Counts overlap. Verus runs with --no-cheating; original Coq reproduction passes. No custom proof assumptions introduced. The V5 abstract consensus proofs, Replica, round rules, Orderer, pipeline and batch application source are byte-identical. The I/O refactoring is tested, not formally verified; actual peer routing/channel/codec refinement and global decision provenance, lane progress, response composition and client linearizability remain open. No new liveness or performance claims. No independent review performed.

## V6 single-machine measurements (user CSV)

All three replica processes and the single Python client ran on **one physical machine**. These are not inter-machine network results. Configuration: 3 replicas, 4 physical cores per replica, transport group 32, 32 clients (1,024 maximum in flight), 32 lanes, 1 consensus worker, 1 client I/O worker, 1 peer I/O worker, 2 pipeline rounds, peer coalescing 16, 5-second measurement. All 15 trials completed with zero client errors.

| Consensus batch | Median KV ops/s | p50 ms | p95 ms | p99 ms | Sampled empty % | Sampled local fast % | Median reported queue drops |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 22432.00 | 45.774 | 51.801 | 57.069 | 0.07 | 99.98 | 39031 |
| 4 | 87302.40 | 9.695 | 23.280 | 43.296 | 6.47 | 99.74 | 32982 |
| 8 | 135806.40 | 5.932 | 15.798 | 29.230 | 21.84 | 97.79 | 12715 |

All three configurations had median sampled application lag zero and median peak reorder buffer occupancy 63/64. Protocol counters are cumulative, not exact measurement deltas. The original CSV was supplied by the user, not generated by CI. Exact run commit/hardware metadata are not in the CSV. No attribution of the speedup to individual optimizations is established.

## Multi-machine CloudLab experiments (current five-host reservation)

See [docs/cloudlab.md](docs/cloudlab.md). The Python controller is adapted from the lock repository (ltseng3/lock at 997e477e). The default topology uses the five supplied public SSH hosts apt036, apt033, apt031, apt029 and apt030. The user-confirmed mapping is node0–4 to 10.10.1.1–5 on the private Ethernet interfaces. Preflight validates the configured addresses and routes and records actual link types; the InfiniBand port is active separately. These are TCP/Ethernet runs, not IPoIB or RDMA. Node4/apt030 is the local controller. The three-replica configuration uses nodes 0–2 with clients on nodes 3–4; the five-replica configuration uses all five with clients on nodes 3–4 on separate physical cores. Client traffic targets remote replicas, never a colocated replica. The two client hosts are held fixed across both configurations, though five replicas share NIC/memory resources with clients on those hosts.

```bash
git fetch origin
git switch dev/v7-sparse-recovery
git pull --ff-only
python3 experiments/run.py --setup  # once per fresh reservation; installs missing dependencies
python3 experiments/run.py --smoke
python3 experiments/run.py
# Full concurrency/batch sweep:
python3 experiments/run.py --suite experiments/suites/scaling.json
```

Setup installs missing Ubuntu/Debian packages with passwordless sudo and the pinned Rust toolchain as the experiment user, then runs preflight and exits. Rerunnable; ordinary benchmark commands never install packages. For another reservation supply a matching topology JSON. Default is both 3 and 5 replica counts. Use --replicas 3 or --replicas 5 for one count, --max-trials 1 for one trial per count, or --controller-node N if running on a different listed node. The controller waits for all clients to exit, stops all replica processes between trials, and only after the complete sweep collects per-host raw run directories via SSH/rsync (local copy on the controller) and writes summary.csv. Ordinary failed trials are recorded; uncertain cleanup stops the run without pulling mutable logs. Old eight-host topology files remain available with --topology. CloudLab hardware and SSH deployment still require a smoke test on the reservation.

Clock preflight excludes SSH connection startup by sampling over a ready persistent SSH subprocess. The 100 ms bound is unchanged; clock failures stop the sweep instead of repeatedly launching invalid cases. See docs/cloudlab.md.

## V7 sparse recovery (development)

Based on V6 CloudLab revision d5d9c1c. V7 accepts decisions for every valid absolute log position instead of discarding those beyond the active consensus window. Sparse storage preserves the exact first value; conflicts fail closed. Installation is still lane-ordered and constrained by the verified merge ring, application remains globally ordered. Ingress awaits bounded queue space; independent per-peer egress still drops on full to isolate slow/crashed peers. Default communication queues are 65,536, configurable via RABIA_QUEUE_CAPACITY or controller --queue-capacity (maximum 262,144). One rotating peer per lane per 200 ms tick requests up to 256 installed decisions; no per-future-arrival request storm. Retains broadcasts on installation, including learned decisions. No change to Weak-MVC rules or wire protocol. This is not a proof of distributed recovery liveness: authentic input, fair delivery/processing, sufficient resources and eventual watermark progress remain obligations. The new executable sparse store has exact acceptance, non-overwrite and removal contracts and proof negative controls. Real CloudLab overload tests are essential. See docs/cloudlab.md for readable summaries and automatic tarball/scp output.

### Initial V7 validation checkpoint

Exact code revision [e736807e](https://github.com/ltseng3/rabia-rs/tree/e736807ee8123ac7abbc1bb99de7889f73136ae8): [Rust CI](https://github.com/ltseng3/rabia-rs/actions/runs/49193916967) and [Verus/Coq CI](https://github.com/ltseng3/rabia-rs/actions/runs/49193916953) both completed successfully. 33 Rust tests passed in debug and release, 27 Python tests, all TCP process regressions, rustfmt and Clippy. Verus roots report 31/51/63/28/7/26/91/33 verified items, zero errors (counts overlap); 33/33 proof mutations rejected with substantive proof errors, including discard far-future, accept conflicting decision and remove wrong slot. No custom axioms or trusted project proof bodies added. The actual sparse HashMap relies on standard vstd map contracts, and its contracts prove exact insertion, conflict/duplicate handling, capacity and removal. Local proofs do not establish decision provenance or distributed progress.

The real three-process TCP pause/resume regression uses four lanes, two rounds, one ordering worker, queue capacity 256; SIGSTOP pauses replica 2 after one committed write, replicas 0/1 complete 320 more writes, SIGCONT resumes replica 2, all converge to 321 applied/executed slots with no future entries and no fresh requests needed. The resumed replica learns 189 decisions; last sampled counters report 188 ingress waits and zero outbound drops on all replicas. A subsequent read from replica 2 returns the last written value. This demonstrates recovery in this tested finite schedule, not a guarantee of recovery under arbitrary drops, overload or failures. No CloudLab V7 results yet. Run the same V6 quick sweep first (96 logical clients, 3/5 replicas, 8/32 lanes, CB4/8/16); compare failures, drain, pooled latencies, throughput and cumulative queue/recovery counters. Use --queue-capacity 4096 or 262144 for same-version controls.


### V15b.3 candidate: peer framing and live outbound byte credits

The peer protocol now uses magic `RB10` and a four-byte big-endian length prefix (client framing remains the legacy two-byte format). Peers reject RB09 before reading its body. The decoder rejects zero or excessive lengths before resizing the receive buffer. The payload body still encodes scalar keys/values, and MAX_FRAME remains 3747 bytes; the wider prefix does not itself enable larger requests. Exact encoded lengths allocate the outbound vector to the requested size rather than always reserving MAX_FRAME. Encoding checks the computed size against the actual body.

Each destination now enforces both its existing queue count and a logical framed-byte budget (`RABIA_PEER_QUEUE_BYTES`). The default is (queue capacity + coalescing batch count) × (MAX_FRAME + 4); the configurable range is one maximum frame through that default. Credits are charged per destination and retained until successful transmission (including dequeue, coalescing and reconnect/retry). Queue-count or byte refusal retains the existing drop/replay policy and drop counter; cancellation releases the permits. No change to consensus thresholds, ordering, recovery or client semantics. Tests cover malformed prefix before resize and credits held after dequeue. This is bounded logical outbound traffic, not a process RSS cap: shared frames are conservatively charged per recipient, coalescing copies, allocator capacity/metadata, decoded messages, admission, future and retained decision history, catch-up and application state are not covered by this byte budget. Full binary KV support and end-to-end memory accounting remain outstanding. Measure allocation/CPU, p99, drop/recovery counters and throughput; no performance improvement is asserted without benchmarking. Transport and semaphore behavior are Rust-tested, not end-to-end Verus-proved.


## V16b experimental point-serving integration (separate benchmark branch)

Base: `05f71b609b5e6940f51a65bc2aa7739587f98b64`. This branch is
intentionally an incremental performance probe, not full V16b activation.
Use `RABIA_V16_POINT_BENCH=1` (suite field `v16_point_bench: 1`) on
**all** replicas of a fresh disposable cluster. Default 0 preserves the
V15 serving backend. Startup logs explicitly identify the backend.
The experimental handshake uses R16P instead of RB11 and compares the
fixed V16 policy descriptor; mixed legacy/ordered replicas cannot exchange
accepted peer traffic. The descriptor's V16 codec version is reserved
for future activation; actual scalar and RC01 command bytes are unchanged.

The real application thread now normalizes validated scalar/RC01
decisions into exact Range, Put with previous KV, and exact DeleteRange
with previous KV, then invokes the existing OrderedApplication installer.
Its cursor, replay suppression, revision increments, metadata, response
and change generation execute on every replica. Local results project
back to the existing AppliedValue/RC01 or scalar reply path; the existing
V15b.6 ready-prefix vectored writer remains in use. No alternate KV
state is authoritative in ordered mode. Non-origin results are generated
and discarded, not used to change replicated semantics. Canonical legacy
commands are checked again at apply, including learned/catch-up decisions.
Invalid point fields fail before admission or before installer invocation.
The fixed experiment policy allows nonempty keys of at most 64 bytes,
values at most 4096 bytes, one scanned/deleted entry, 4184 logical reply
bytes and 8368 change bytes. Empty keys and oversize fields close the
RC01 connection before admission (not an API error claiming a mutation).
Counter bounds follow the existing global slot cap. Unexpected installer
or application errors are process-terminal. Scalar/RC01 share one byte
namespace and retain the V15 previous-value projection.

The point benchmark **does not** serve V16 Range intervals, R16 responses,
V16 command framing, transactions or etcd gRPC. Full canonical V16
activation, runtime identity/refinement, positional reply reservations
and accounting for independently owned value allocations through writer
queues are still open. This is a bounded-duration private-LAN experiment,
not a process-wide memory bound. Existing admission, retained-body and
connection limits still apply; independent decoded value allocations
and transient result vectors are additional costs. No new proof
assumptions, thresholds, proof sources or index trust sites are changed.
The ordered kernel remains conditional on the existing reviewed
standard-library adapter, not unrestricted no-cheating verification.
Owner approval of the TCB and complete resource integration remain
required for release. Do not extrapolate point-mode results to wide
Range or full metadata-bearing response cost.

Experiment D-point compares (a) V15b.6 exact checkpoint, (b) this revision
with old backend, and (c) this same revision with ordered mode. Use
identical scalar/RC01 workloads and controlled rates, alternating arm
order on repeats. Existing Experiment C measured 1,299,565 binary ops/s,
4.35 ms p99, 1.05 us aggregate client I/O CPU/op and 12.11 us aggregate
server CPU/op at 1.3M offered. Those are single-trial reference numbers,
not acceptance thresholds. Ordered normalization allocates owned keys
for scalar operations and independent Put values; the installer
materializes results/changes for a batch, even on non-origin replicas.
This deliberately measures the actual current kernel before optimizing
it. Preserve short windows because retained history is not reclaimed.

Tests: extend the existing three-process binary smoke with ordered mode,
split/coalesced workload, concurrent reference history, scalar interop,
invalid whole groups and pause/resume catch-up. Unit tests cover empty
slots, replay, exact previous-value projection, bounds and mixed
handshake modes. Existing verification and differential gates remain
required. Candidate CI and CloudLab measurements must be inspected
before acceptance. No claims of end-to-end verification or performance
improvement are made.

Run on the controller: `python3 experiments/v16_point_compare.py --dry-run`
then `python3 experiments/v16_point_compare.py` from this branch.
The driver uses detached worktrees, preserves suites, logs, summaries,
source revisions, hashes and SCP instructions. The new workload is a
point-only regression measurement; full V16b integration follows after
measuring and reviewing these results.

## V16b.1 — policy and immutable command boundary (review increment)

Parent: [7b28c116](https://github.com/ltseng3/rabia-rs/commit/7b28c116a0e572a57139e6aefef7f64d29845b5a).
Independent pre-activation checkpoint: 05f71b609b5e6940f51a65bc2aa7739587f98b64.
Frozen serving baseline: b0b058dc8ae3227ba235836b41edb1a4f4905053.
Experiment D measured the parent, not this increment. Keep all three
checkpoints and do not compare unmeasured changes against those numbers.

### Owner decisions and trust boundary

On 2026-12-16 the owner explicitly approved the six audited standard-library
forwarding functions and opaque remaining-iterator model described in
"Conditional stable-index refinement", conditional on their contracts,
exact source and toolchain audit. The reviewed adapter SHA-256 remains
6bdb90261403fa90d2037db0feadc9d577fae9a66851bf2eeaebd1fb67b7acd4
(src/v16_index.rs), Rust 1.99.1 and Verus 0.2026.10.18.7d82994. The seven
expected --no-cheating diagnostics, 89 proof mutations, reference lock and
existing SMT/Coq/Verus gates are unchanged. This is not unrestricted
no-cheating verification or an end-to-end proof. Owner also approved
rejecting empty keys in V16 (no required legacy compatibility), the
provisional matched point-regression targets (99% of offered 1.3M
binary operations/s, p99 and aggregate CPU/op within 15% of V15b.6,
preferably under 60% of one application core), and separate review of
history reclamation if needed. None is new performance evidence.

### Changes and precise scope

- src/v16_policy.rs: the immutable descriptor is now 39 bytes:
  RV16, descriptor/application-semantics version 2, command format
  (0 = experimental scalar/RC01 point, 1 = canonical V16), command codec
  version (1 for either current format), followed by eight u32 big-endian
  limits in the existing order. A point policy must allow all validated
  exact operations and their previous values and before/after images;
  scalar keys and values have fixed widths 4 and 8. The binary command
  byte cap applies to the encoded body; scalar batches retain the bounded
  inline format and operation count. The descriptor includes no queue,
  byte-pool, connection or local reply-admission capacity settings.
- src/runtime.rs: the selected fixed policy is stored in Cluster, sent
  and compared exactly on every peer handshake, passed to peer decoding,
  lane owners and the point application owner. R16Q intentionally replaces
  R16P for this increment; old point peers and RB11 peers cannot join
  the policy-bound mode. RB11 remains the default frozen-style
  benchmark control, not a V16 compatibility requirement. Mismatched
  peers fail the handshake; no rolling upgrade claim. The router checks
  its assigned identity and command/reply cardinality before registering
  replies or exposing a batch to the lane.
- src/v16_wire.rs: one parser checks canonical magic, version, operation
  count, field lengths, nonempty keys, tags, flags, span encodings,
  nonnegative limits and exact consumption. validate_command is a
  nonmaterializing path; CommandBatch::decode uses the same parser and
  only afterwards allocates independent Put value owners. Structural
  validation is separate from deterministic state-dependent application
  errors. Do not reject a valid Range solely because its eventual scan
  might be too expensive.
- src/wire.rs and src/batch.rs: the negotiated policy is applied before
  the peer retained-body copy for Request, Proposal, State, Known Vote
  and Decision (including catch-up). The lane independently validates
  commands before accepting them. DecodedBatch distinguishes canonical V16
  bytes from the legacy point body; count is the validated header count.
  The opaque consensus command envelope and exact equality of the full
  immutable bytes remain unchanged. Reserved idle commands are recognized
  exactly by the lane and are not ordinary requests.
- src/smr.rs: policy-bound lanes reuse the existing bounded known map to
  bind a full BatchId (origin, incarnation, sequence) to the first accepted
  validated Command. Known conflicts fail closed before cached decoding
  or application. Binding alone does not add pending/staged eligibility.
  Local admission, Request, active/deferred Proposal/State/Known Vote,
  retained future messages and learned decisions all use validate;
  exact installed Decision equality is the pre-existing safe bypass.
  Retained future decisions are bound at receipt rather than only when
  their gap closes. Future messages dropped by the existing speculative
  capacity policy are not accepted and do not create identity bindings.
  Existing exact lane partition checks imply that one identity has one
  owner lane on a replica. The registry retains full commands, not a hash
  or a second copy of the underlying payload. No new global mutex.
- src/runtime/v16_point.rs: point admission uses the policy validator;
  application revalidates and uses the agreed application limits. Both
  current serving loops explicitly reject canonical V16 bodies rather
  than silently treating them as scalar/RC01. Canonical peer codec and
  lane paths are executable and tested by policy-bound Orderer tests,
  but canonical client transport, full V16 serving selection, R16 reply
  encoding and live reply credits are deliberately not activated in
  this increment. The live ordered mode remains point-only.

### Invariant, costs and remaining obligations

For a policy-bound lane, successful validation of a non-idle command
establishes or checks the exact identity binding before it can become
eligible or be installed; known entries are not retired. Same ID and
same full command are allowed; different content with the same ID is a
terminal ConflictingOrder at the lane. Independent identical operations
with distinct IDs remain independent. The binding is replica-local,
not Byzantine authentication, decision provenance, persistent incarnation
identity, global trace refinement or logical client-request deduplication.
Origins still use the existing random incarnation and checked sequence;
the crash-stop/no-restart assumption is unchanged.

Tradeoff: checking full byte equality and retaining identities from
accepted state/vote/future traffic adds owner-local lookup work and can
keep an already charged peer allocation alive after a speculative message
is superseded. The existing max_log + max_pending registry cap and peer
byte pool still apply; the registry can reach capacity sooner in this
mode. Capacity exhaustion remains fail-closed, never a silent identity
eviction. This is not an RSS bound. The existing future-message count and
byte refusal order, proposal eligibility, quorum, coin, decision rules,
log installation and recovery semantics are not changed. No speculative
buffer drop is converted to a new proposal. Measure extra validation and
retention cost in D-repeat before optimizing. Do not add a hash-only
identity or truncate retained history without separate approval.

### Verification and reproducibility

New negative tests exercise all six command-bearing event paths in both
point and canonical policies, across open and closed windows, including
malformed peer/catch-up bodies, direct lane injection, conflicts after
installation, separately allocated exact replay and fresh identities.
The canonical validator is also checked against the existing codec's
truncation/mutation cases. Descriptor tests flip every byte; real TCP
hello tests cover mixed backend, policy limit and command format mismatch,
and matching reconnect after rejection. No existing proof control is
removed; these new controls are executable tests, not new Verus theorems.

Run the existing Rust and formal CI workflows at the exact new revision:
cargo test --locked, cargo test --locked --release, separate index growth
test, cargo fmt --all -- --check, strict Clippy, Python and TCP smoke,
checks/run_smt.sh, the existing proof/audit and mutation scripts with
pinned Verus, and pinned etcd oracle and original Coq reproduction.
The parent Rust and formal runs 49908622825 and 49908622852 succeeded.
This increment was edited through the GitHub connector; the authoring
environment has no pinned Rust/Verus installation or direct git network
access. No local execution, new CI success, new CloudLab measurements or
independent audit is asserted until exact-revision evidence is available.
Do not activate canonical serving or start V16c from an unreviewed build.

### Boundary follow-up and first-revision CI evidence

Initial implementation [8d5ed95e](https://github.com/ltseng3/rabia-rs/commit/8d5ed95e3691fdfb83e5a2c200585a89d4cca90e):
[Rust CI 49919126963](https://github.com/ltseng3/rabia-rs/actions/runs/49919126963)
passed locked debug and release (119 tests per profile), 76 Python tests,
index growth, TCP smokes (both modes), the pinned etcd differential
oracle and strict Clippy. The formatting gate failed with five rustfmt
diffs. SMT and Coq jobs in
[formal CI 49919126947](https://github.com/ltseng3/rabia-rs/actions/runs/49919126947)
passed; the formal mutation job was still running when this follow-up
was prepared. Do not inherit a passing conclusion from another revision.

This follow-up applies the exact rustfmt corrections, passes the
negotiated policy object itself to the admission boundary, checks the
sum of validated split-body operation counts before reserving/reply
registration, rejects canonical bodies at the still-legacy client
boundary, and checks the exact reserved idle envelope at peer decode
as well as the existing lane check. Scalar and RC01 point tools are
retained only for comparable performance experiments. Added negative
controls exercise real TCP old-magic and codec-version mismatch followed
by a successful reconnect, canonical/point cross-format rejection,
malformed reserved idle envelopes, and speculative capacity drops
that must neither bind an identity nor make a command eligible.
All gates must run on the new exact revision. No tests, thresholds,
formal contracts or accepted TCB source were weakened.

## V16b.2a — sampled owner-local observability and D-repeat preparation

V16b.1 formatting-only checkpoint candidate:
6419aeb2a64bee4b39e68aea25c5c0ca299e3c9c. Its parent 0a341c6b
passed formal CI 49919762985 and all 122 locked Rust tests per profile,
strict Clippy, TCP checks and etcd oracle in 49919762983; the only failure
was a rustfmt line wrap in the new handshake test. The formatting-only
revision is preserved separately on dev/v16b-policy-identity; consult
its exact-revision CI, not the parent conclusion. This branch is a
measurement candidate, not a serving or optimization milestone.

### Measurement implementation

- RABIA_V16_SAMPLE_EVERY=0 (default) disables the new timing and registry
  diagnostics. Set 256 initially (1..65536 accepted). The existing
  RABIA_PROFILE switch remains independent and retains its handoff clocks
  and Linux thread CPU evidence. Both must be matched across comparison
  arms; measure with the new switch off and on at the same revision.
- src/runtime/v16_profile.rs provides owner-local cumulative sampled
  elapsed nanoseconds and counts, with no shared timing atomics, new
  locks or per-operation clock calls. The first sample and every 16th
  sample emit rabia_v16_stage with wall-clock Unix ns for offline
  alignment. Samples are every N owner events, not independent random
  draws; periodic traffic can alias. Compare multiple intervals and
  operation mixes before attributing costs. The disabled path reads no
  clock. Timing is elapsed, not CPU time; blocking send times include
  queue backpressure. Existing thread CPU samples are authoritative for
  CPU/op. Logs are cumulative since process start; snapshots need not
  align to the exact measurement window.
- src/runtime/v16_point.rs samples normalization including both temporary
  vectors, then verified install (separate empty/replay/applied buckets),
  then projection/result disposal, then reply-queue blocking_send.
  rabia_v16_stage owner=ordered_apply array indices:
  0 normalization, 1 empty install, 2 replay install, 3 applied install
  (order tracking + application execution + response/change construction),
  4 output processing, 5 reply enqueue. Unused indices are zero.
  rabia_v16_shape cumulative array:
  0 Range inputs, 1 Put inputs, 2 DeleteRange inputs, 3 scalar owned
  key bytes, 4 normalized value bytes, 5 output change count, 6 response
  entry count, 7 local results, 8 remote results. Input counts include
  replayed batches. Shape counts and byte totals are logical observations,
  not malloc counts or physical allocation sizes. Shape observation is
  outside the verified install timing; projection/disposal includes
  sampled output observation. No kernel contracts or trusted index code
  changed. The verified transition couples order admission, operation
  execution and result construction; the applied-install time is not
  falsely split among those costs. Homogeneous read/write controls and
  future focused operation benchmarks are needed for finer attribution.
- src/runtime.rs adds merge_send (stage 0 blocking send to application)
  and reply (stage 0 registration, stage 1 applied-result dispatch)
  sampled owner timings. Existing q_apply/q_reply transit diagnostics
  remain unchanged. The profile switch is local, not a deterministic
  replicated policy field.
- src/smr.rs records per-lane validation calls and sampled full-validation
  elapsed time (including cache reuse and binding when applicable),
  exact identity lookups/matches/conflicts, bind calls/sampled elapsed
  time, new/reused bindings, capacity failures, installed and uninstalled
  counts and peak uninstalled. Bind time is nested in validation time
  for some paths; never sum them as disjoint CPU stages. Uninstalled
  binary backing capacities are counted per identity reference, not
  unique physical allocations and not exact retained charges. Scalar
  inline commands are excluded from that byte metric. Counters are
  updated only when profiling is enabled; the existing registry and
  identity checks remain authoritative. Per-lane cumulative
  rabia_v16_identity is emitted at recovery ticks and on terminal lane
  failures, so a capacity failure is visible even without a later tick.
  No speculative binding is retired, and uninstalled does not mean
  abandoned. Separate age/ownership attribution remains open.
- RABIA_V16_POOL_SNAPSHOT=1 is an independent, default-off invasive
  diagnostic. src/byte_pool.rs uses a nonblocking attempt at the
  existing pool lock, inspects at most 4096 tracked entries, releases
  the lock before emitting rabia_v16_pool. Live/expired charges count
  each tracked allocation once (including overhead); complete=0 means
  a nonrepresentative prefix, not an estimate of the whole pool.
  Unclassified charge includes unvisited entries and in-flight
  reservations. Even complete observations are not a simultaneous
  strong-reference snapshot across threads. Hash-table traversal can
  take longer than the entry cap suggests; never use this option in
  headline performance runs. No collection, reclamation, new lock,
  or RSS claim. Existing pool counters still report total charged bytes.

### Reproducible CloudLab driver

experiments/v16_d_repeat.py uses the shared point-compare runner and
committed detached worktrees. Default: three repetitions of seven
workloads with rotated arm order and matched per-repeat seed, three
replicas and two client hosts on the existing APT5 topology, 8 server
cores, 16 client cores, 16 lanes, 4 consensus/peer/client workers,
consensus batch 128, transport group 64, 250 clients, 64 keys, 50% writes,
1s warmup / 5s measurement / 1s drain. Same caps and settings as D.
Arms: frozen V15b.6 b0b058dc, ordered point parent 7b28c116, formatting-only
6419aeb2, candidate instrumentation off, candidate on. Optional separate
pool-diagnostic arm; optional all-read/all-write controls. Scalar
800K/1.3M, binary 4B key/8B value 400K/800K/1.3M, 4B/256B 150K,
4B/4096B at explicit --large-rate (default and initial cap 10K).
At 10K with all distinct 4KiB writes, six warmup/measurement seconds
would introduce about 246 MB body bytes before overhead and replication;
this conservative initial cap is not a network saturation estimate.
Check actual retained charges, late/unsent requests and link speed before
increasing duration or load. The 256B case uses 4B keys rather than the
historical D 16B keys; comparisons must be matched within D-repeat.

From a clean controller checkout with all commits fetched and topology
validated:

    python3 experiments/v16_d_repeat.py --candidate HEAD --dry-run
    python3 experiments/v16_d_repeat.py --candidate HEAD --reps 3
    python3 experiments/v16_d_repeat.py --candidate HEAD --reps 3 --no-profile
    python3 experiments/v16_d_repeat.py --candidate HEAD --reps 3 --pool-diagnostic --operation-mix-controls

Record exact candidate SHA, topology, suite, plan, per-arm raw logs,
source, per-replica binary hashes, summary and archive digest. The
driver checks expected backend, exact source, three identical server
binary hashes and instrumentation marker/evidence; fails on non-OK
trial rather than hiding it in averages. Existing harness preserves
thread CPU windows and raw evidence. Compare A/B/C separately, then
candidate off/on under matching existing-profile setting. Raw samples
are not exact interval CPU or independent trial replicates; compare
paired per-repeat deltas and report spread. The driver prepares and
collects evidence; no new CloudLab experiment or performance result is
claimed here. Do not interpret a read-only workload starting from empty
state as a populated-key Range benchmark.

### Verification and scope

Existing formal/negative controls and CI gates remain unchanged;
Rust CI additionally compiles the D-repeat driver and checks its CLI.
New tests check sampling and identity metrics across bind/install/replay/
conflict; existing tests remain authoritative for behavior. No change
to consensus, revision metadata, replay suppression, reply semantics,
history lifetime, policy, or the approved trusted index boundary.
The target remains an eventually formally verified, high-throughput
leaderless etcd v3-compatible service: retain exact count/metadata/change
semantics, avoid point-only shortcuts in the general API and keep
measurement separate from protocol state. Fine-grained per-operation
execution versus materialization attribution, sampled ownership age,
actual D-repeat/overhead numbers, formal whole-Orderer identity
refinement, handshake ACK, and live canonical reply-credit integration
remain open. Do not activate full canonical serving or transactions.

### V16b.2a follow-up — evidence validation and diagnostic controls

V16b.1 exact-revision Rust CI 49924432703 and formal CI 49924432629
both passed at 6419aeb2; this is the accepted comparison checkpoint.
The first observability commit is 6e7ca35e55f9216721ad1499529fbfc6df973b17
(Rust CI 49925081232, formal CI 49925081151). Follow-up adds sampled
identity lookup+equality elapsed time (nested in validation, not
additive), a separate binding countdown instead of modulo, a capacity
failure regression, and a nonmutating pool live/expired/reservation
snapshot regression. Pool records now include Unix ns. The new TCP
smoke executes the ordered scenario with diagnostics enabled at sample
interval 1 and checks all three replicas emit all required records.
This test does not measure overhead.

The D-repeat driver now accepts repeatable --workload filters, e.g.
--workload binary-8b-1.3m --reps 5, and checks that the candidate contains
the observability module. It passes the same archived topology to every
arm, retains the entry script, verifies off-mode has no diagnostic
stage/identity records, and requires pool evidence for the optional
pool arm. With the existing --profile setting (default), combined.csv
includes aggregate server_cpu_us_per_op, apply_cpu_us_per_op,
max_apply_cpu_pct and omitted_profile_threads, calculated from the
existing synchronized thread CPU evidence and completed ops/s. Missing
or malformed evidence fails the trial. These aggregates are measured
continuous-thread costs, not a claim to include omitted transient
threads. --no-profile is a separate throughput/latency-only experiment;
it does not produce authoritative CPU/op. CI now fetches full history
for the Rust job and executes a bounded five-arm D-repeat dry run in
detached worktrees (no SSH), in addition to pure Python tests for arm
rotation, CPU evidence and profile-setting validation. The original
formal workflow is not changed. No actual CloudLab run has been made.

### V16b.2a final review corrections and point kernel diagnostic

At e058e340 (Rust 49925579970) both locked profiles passed 126 tests,
79 Python tests passed, the five-arm D-repeat dry run and diagnostic
three-replica TCP smoke passed, as did Clippy, index growth, and the
pinned etcd oracle. Only two rustfmt wraps failed. Apply those exact
corrections without changing runtime behavior. The earlier 6e7ca35e
formal workflow 49925081151 completed successfully; its Rust job had
one formatting and one Clippy failure (subsequent commit corrected
the manual modulo lint). All gates must still pass at the final SHA.

For the low-rate workloads, --sample-every is the maximum interval:
the driver lowers it to min(maximum, max(1, offered_ops_s *
duration_seconds / (consensus_batch * 64), integer floor)) to aim
for roughly 64 samples even with full batches. For example 256 at
1.3M/5s/128, 6 at 10K/5s/128. Actual completed traffic, empty slots,
partial batches and periodic reporting affect coverage; this is
not a statistical sampling guarantee. The effective interval is
recorded in each suite, startup marker and combined.csv. The archive
now retains both the wrapper and the named shared driver.

The separate examples/v16_point_timing.rs diagnostic uses the actual
unchanged Application::apply API, 64 populated four-byte keys,
8/256/4096-byte values, and distinct homogeneous exact Range hit/miss,
Put with previous, and DeleteRange with previous blocks. Delete keys
are repopulated outside the timed block; inputs are already normalized,
and elapsed time includes result construction and disposal. It excludes
ordered batch installation, RPC, consensus, admission and queue costs.
This is useful alongside the existing v16b_timing range-width probe,
not a substitute for D-repeat. Run in an isolated pinned environment:

    cargo run --locked --release --example v16_point_timing -- 1024

The argument sets blocks per operation and value size (64 operations
per block); 16 untimed warmup blocks precede each case. The reported
upper median is elapsed ns/op, not a CPU or allocation count. CI
runs a four-block functionality smoke only, with no latency threshold.
No kernel contracts, proof sources or trusted adapter changes.

## V16b.2c — bounded point normalization and compact application outcomes (candidate)

**Evidence motivating the change.** The owner's single-repeat D-repeat archive
at `9910956` supplied a matched 1.3M RC01 4-byte key/8-byte value, 50% write
control: ordered instrumented-off 1,299,375 ops/s, p99 4.57 ms, busiest apply
72.6% (~559 CPU ns/client completion per replica). The corrected
observability checkpoint `aa16165accb1030859d19cf99ccc5112c40b5c53` changes
only the point microbenchmark's formatting; its Rust and formal CI passed.
The subsequent local capacity probes used 384 clients, batch 128/group 64,
16 lanes, four ordering/client workers, four rounds, majority, 1 s recovery,
1 GiB each retained body budget and 256 MiB peer queue; 1 s warmup/5 s
measurement. The legacy control at 12 cores/six peer workers completed
2,045,399 ops/s at 2.05M offered (p99 6.69 ms, busiest apply 25.6%, 192
future count drops). Ordered A (8/4) at 1.7M offered completed 1,681,199
(p99 16.02 ms, busiest apply 96.4%). Ordered C (12/6) at 1.7/1.85/2.05M
offered completed 1,671,086/1,716,896/1,828,528 (p99 18.01/27.02/22.22 ms,
busiest apply 94.2/98.6/99.6%). Ordered D (16/8) at 1.85/2.05M completed
1,760,768/1,881,141 (p99 20.79/26.60 ms, busiest apply 98.0/98.8%).
D at 2.05M delivered only 91.76% and had 1,086 future count drops; it
used 6.50 of 16 server core equivalents on average. These are short,
single trials from owner stdout, not a sustained acceptance result.
Client completion counts are not synchronized application-execution
counts; CPU ns/op estimates are diagnostic. The combination motivates
reducing sequential apply work, not changing the quorum or widening
the application window. No performance result for this new code yet.

**2c.1–2: normalization and ownership.** `src/binary.rs` exposes the same
Reader's validated field offsets through `visit_point_ranges`; existing
`visit_points` delegates and retains the same tags, limits, exact count,
truncation and trailing-byte checks. No new parser or codec. The runtime
point owner allocates one descriptor Vec at MAX_BATCH and clears it
between slots (before any blocking reply enqueue). Binary keys are slices
of the current immutable command, through those checked offsets; scalar
keys are inline [u8;4], not separately allocated Vecs. The operation Vec
still contains borrowed operations and is allocated per nonempty batch;
keeping it scoped avoids lifetime erasure, unsafe, or pinning earlier
commands. Put values still copy into independent SharedPayload owners,
exactly as before; no small stored value now pins a large entire command.
No change to binary/scalar shared namespace, ordering, field bounds or
activation. Malformed bodies cannot reach installation; partially prepared
descriptors are discarded on terminal error or before the next prepare.
The descriptor buffer is bounded by MAX_BATCH; not an RSS accounting
claim. Shape field 3 now counts inline scalar key bytes instead of
heap-owned scalar key bytes, field 4 still counts copied value bytes.

**2c.3–4: compact verified projection and change-buffer recycling.**
`OrderedApplication::install_point_slot` is an additional verified
point-adapter entry, using the same ApplicationOrder::install, slot
bound, replay key and full application_step/batch_steps relation as
the original install_slot. It returns PointInstalled (Empty, Replay,
Applied) with one compact result per original position, retaining the
exact error, logical change and response-entry counts, and only the
first response value on the origin (including present empty values).
It moves that value out of the full response rather than cloning it.
Non-origin replicas retain no value in the compact result. The
execute_point_batch loop retains the full outcomes and state trace in
ghost state and proves the positional projection against that full
witness. The original canonical full-result installer and its theorem
are retained. The runtime uses the compact method with the same MAX_BATCH
and origin predicate; every operation still executes and every error
is still detected, including an error before subsequent operations.
No early return truncates execution. The projected interface is not
an etcd response, watch or MVCC event stream. Existing exact field
validation and canonical activation guards remain mandatory.

Each operation still constructs its full verified response and change
images before compacting them immediately. In particular, this is **not**
a proof that remote response/change construction can be skipped. It
eliminates keeping the full batch of those objects live and retains
only compact positional records. For Put, the existing transition body
is factored into put_reusing_changes, with an internal precondition
of an empty Vec. The original put delegates using a new empty Vec and the original one-element vec! allocation after successful preflight (recycling disabled).
The compact batch recycles the cleared Put change allocation across
successful puts, including across intervening reads/deletes. A failed
Put may discard its scratch; no stale change can survive. Clearing
releases the entry/value owners before the next operation, while the
allocation is reused for one logical Put change; capacity is allocator/Vec dependent and may exceed one.
Range/DeleteRange still materialize their vectors and execute their
original preflight and mutation paths. Reusing a Vec rather than
changing the public Change/Applied representations keeps their existing
specifications, oracle, reply-budget size accounting and future watch
semantics intact; compact-path Vec push may reserve extra capacity on its first
allocation. The original full-result path retains its one-element vector construction. The compact path still allocates an operation vector and
a compact result vector per nonempty batch. This is an incremental
optimization, not a complete removal of per-operation allocation.
Future work may avoid physical remote response construction or use
inline payloads, but must prove all logical outcomes and deterministic
limit errors, preserve the original full path for actual V16 replies,
and account for retained backing/temporary storage before activation.

**Observability and correctness.** Stage 3 (applied install) now
includes per-operation projection/disposal and change-buffer recycling,
previously much of that was stage 4; compare the sum of stage 3+4 and
synchronized thread CPU rather than directly comparing stage 3 or 4
alone. No new clocks on disabled path. Existing shape counts and
reply position are preserved. Added executable full-versus-compact
differential histories (including errors, arbitrary byte range shapes,
empty values, repeated keys, different incarnations, replay, empty
slots and full metadata snapshots) plus bounded normalization reuse
test. New proof mutations target projected outcome, empty-slot result,
and wrong operation position. The same reviewed index source and
seven trust sites, original proof statements, no-cheating/source-audit
gates, pinned tools and oracle remain; no new trusted function,
unsafe, dependency, or protocol/wire change. Treat failed CI as
a blocker, not a completed checkpoint. No end-to-end or durable
linearizability claim.

**Reproducible capacity probes.** Controller-only offered-rate bound
in experiments/run.py increases from 1.3M to 2.2M; no change to
MAX_BATCH, protocol or existing D-repeat defaults. Checked-in
v16-point-capacity-{c,d,legacy}.json reproduce the resource
configurations above, with C also including the 1.3M control under
matched hardware. From node4, on the exact committed candidate:

```sh
python3 experiments/run.py --replicas 3 --suite experiments/suites/v16-point-capacity-c.json --dry-run
python3 experiments/run.py --replicas 3 --suite experiments/suites/v16-point-capacity-c.json
python3 experiments/run.py --replicas 3 --suite experiments/suites/v16-point-capacity-d.json
python3 experiments/run.py --replicas 3 --suite experiments/suites/v16-point-capacity-legacy.json
```

For an attribution repeat, use the existing D-repeat driver at 1.3M
with five rotated repetitions; compare this candidate also to
aa16165a on matched C hardware using separate committed harness-rate
adjustment only. Once short probes are healthy, repeat/rotate both
revisions, preserve raw logs, verify source/binary hashes and check
retained-body capacity before extending duration (no history GC).
Provisional target from the owner's discussion: 2M completed at
>=99% offered delivery, busiest apply <=80% (<=400 ns per client
completion), preferably 300–350 ns, p99 <=10 ms, no unexpected
rejections/unknowns/drop/refusals; the previously approved 1.3M
regression gates remain. These are diagnostic point-workload goals,
not acceptance of canonical V16, full etcd, or durability.

## V16b.2c.5a–b — direct verified point projections (candidate)

### Measured evidence from the V16b.2c checkpoint

Preserve `3a17ed289979bef83b5b572b3a14b6ae86d1bc1b` as the green
experimental 2M checkpoint. Rust 49935585775 and formal 49935585901
completed successfully: 128 Rust tests per build profile (plus separate
growth), 80 Python tests, 114 verified application items, zero errors,
92 proof-rejected mutations, original SMT/Coq, exactly seven reviewed
index diagnostics, and oracle 541 etcd / 540 Rust / 24 resource cases.
The checkpoint is not a production/full-V16 acceptance.

The following five-second, single-repetition point trials used 4-byte
keys, 8-byte values, 64 keys, 50% writes, 3 replicas, 2 generators,
16 lanes, 4 consensus and client workers, consensus/transport batch
128/64, 384 clients, 500 us batch wait, 4 rounds, application window
64, majority, 1 s recovery, 1 s warmup and 1 s drain gap before
measurement, 1 GiB retained client and peer budgets, 256 MiB peer
queue. C has 12 physical server cores / 6 peer workers; D has 16/8.
Existing thread CPU profiling on; point-stage sampling off except
where noted. C stdout: 20261217T000210Z-644c61bd (archive SHA-256
ea8155492c1c2fd38eafbbb8bb212cc2dec7ae7af13923914ca9c3667234f043,
owner reported; raw archive not supplied). D and sampled C/D archives
were supplied and inspected.

| Setup | Offered ops/s | Completed ops/s | Delivery | p99 ms | Busiest apply CPU | CPU ns/client completion | Future drops |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before C | 1,700,000 | 1,671,086 | 98.30% | 18.01 | 94.2% | 564 | 0 |
| Before C | 1,850,000 | 1,716,896 | 92.81% | 27.02 | 98.6% | 574 | 438 |
| Before C | 2,050,000 | 1,828,528 | 89.20% | 22.22 | 99.6% | 545 | 0 |
| Before D | 1,850,000 | 1,760,768 | 95.18% | 20.79 | 98.0% | 557 | 0 |
| Before D | 2,050,000 | 1,881,141 | 91.76% | 26.60 | 98.8% | 525 | 1,086 |
| 2c C | 1,300,000 | 1,299,465 | 99.96% | 6.27 | 58.0% | 446 | 0 |
| 2c C | 1,700,000 | 1,697,902 | 99.88% | 8.98 | 74.0% | 436 | 0 |
| 2c C | 1,850,000 | 1,845,792 | 99.77% | 9.98 | 82.8% | 449 | 0 |
| 2c C | 2,050,000 | 1,982,099 | 96.69% | 16.57 | 94.4% | 476 | 0 |
| 2c D | 1,850,000 | 1,843,098 | 99.63% | 11.04 | 78.0% | 423 | 0 |
| 2c D | 2,050,000 | 2,034,913 | 99.26% | 11.95 | 90.0% | 442 | 0 |
| 2c C sampled | 1,300,000 | 1,299,533 | 99.96% | 6.39 | 57.6% | 443 | 0 |
| 2c C sampled | 1,850,000 | 1,844,533 | 99.70% | 9.11 | 81.6% | 442 | 0 |
| 2c C sampled | 2,050,000 | 1,940,172 | 94.64% | 19.23 | 97.2% | 501 | 400 |
| 2c D sampled | 1,300,000 | 1,299,408 | 99.95% | 5.82 | 59.6% | 459 | 0 |
| 2c D sampled | 1,850,000 | 1,846,320 | 99.80% | 10.75 | 77.2% | 418 | 0 |
| 2c D sampled | 2,050,000 | 2,036,738 | 99.35% | 12.06 | 91.4% | 449 | 0 |

Numbers rounded for display. CPU ns/client completion uses the busiest
replica's measurement-window thread CPU divided by client completions/s,
not synchronized counts of individual application executions. At 1.7M
matched C, apply cost fell ~23%, p99 halved, future messages retained
468,600 -> 12,653, unsent 124,006 -> 7,924, peak apply lag 65 -> 9,
peak pending 82 -> 13 and catch-up slots 248 -> 99. At 2.05M matched D,
throughput improved 8.2%, p99 26.60 -> 11.95 ms (-55%), p99.9
46.25 -> 31.17 ms, CPU cost ~16% lower, unsent 825,121 -> 70,399,
future retained 796,990 -> 355,480, catch-up slots 1,028 -> 200
and future drops 1,086 -> 0. Peak apply lag still reached 65.
The D sampled repeat delivered 2,036,738 ops/s, p99 12.06 ms,
p99.9 24.39 ms. The two D 2M observations differ by 0.09% in throughput
and 0.92% in p99; that is not a statistical instrumentation-overhead
estimate. C sampled at 2.05M delivered less and had 400 future count
drops, so do not infer zero overhead. All new 2c trials had zero
unexpected rejections, unknown outcomes, outbound drops or retained-pool
refusals in the available samples. Final D off high-rate counts matched
12,163,501 executions / 148,114 slots per replica; equal counters
are not a proof of equal state. Legacy C at 2.05M was 2,045,399 ops/s,
p99 6.69 ms and apply 25.6% (192 future count drops); 2c D is within
0.51% of its throughput with higher resource use and latency.
The 2M numerical target is demonstrated twice, not a sustained
or repeated matched performance acceptance.

Raw evidence identifiers (SHA-256 of supplied compressed bytes):

- 20261217T001812Z-15bbfcb9.tar.gz:
  `9daa2c7fb3b2a3900033727ec3a1f87a81a005078ccabeb4176bdd3062bb9659`.
- 20261217T002853Z-05feb0d7.tar.gz:
  `62cddeaa5de157323da7bb2cbb202d24474c357acf0007af9646128858392c63`.
- 20261217T003119Z-a3a3d601.tar.gz:
  `f39664e28f1cc6cb77f2a80ac800191dda992b030a4e655bcb6113c016154ab3`.

For sampled stages, select first and last cumulative ordered_apply
and shape records per node inside [manifest.start_ns +
(warmup_seconds + drain_gap_seconds)*1e9, begin + duration_seconds*1e9].
Sum stage-counter differences across the three nodes; divide by sum
of differences in shape[0:3] (sampled operation instances, not distinct
client requests). Do not divide by cumulative totals since startup.
C sampled 147,264 / 211,776 / 221,568 = 580,608; D sampled
152,448 / 209,280 / 226,368 = 588,096. About half reads and half
puts, no deletes in those samples, precisely two-thirds non-origin
in aggregate. Timers measure elapsed time; sampling is not guaranteed
random and includes instrumentation/scheduling effects.

| Sampled ns/op | Before 1.3M (8/4) | C 1.3M | C 1.85M | C 2.05M | D 1.3M | D 1.85M | D 2.05M |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Normalize (0) | 122.36 | 91.19 | 97.04 | 92.70 | 89.07 | 83.77 | 86.19 |
| Empty install (1) | 0.87 | 0.88 | 0.50 | 0.34 | 0.84 | 0.61 | 0.48 |
| Replay (2) | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Applied install (3) | 286.90 | 277.05 | 279.63 | 302.53 | 295.12 | 270.84 | 284.57 |
| Output (4) | 106.37 | 45.69 | 45.38 | 51.69 | 49.01 | 44.52 | 47.32 |
| Reply enqueue (5) | 12.62 | 7.83 | 7.94 | 8.49 | 6.34 | 5.42 | 5.98 |
| Total | 529.12 | 422.63 | 430.48 | 455.76 | 440.38 | 405.16 | 424.54 |

Stage 3+4 must be compared together after 2c (projection moved into
installation). At 1.85M C/D, stages 3+4 account for 325.01/315.36
ns or 75.5%/77.8% of stage elapsed. Stage 3 alone is ~65–67%.
Before and after 1.3M profiles differ in resources and sampling
interval; matched C/D capacity results are stronger attribution
evidence. At 2.05M C node 0 was the slowest (97.2% apply, 387.5
ns stage 3+4); D node 2 was the slowest (91.4%, 346.2 ns
stage 3+4, ~35.7% local vs 32.3%/32.0%); no evidence of a
permanently slow replica or proof that origin share is causal.
D uses ~7.46/16 cores at 2.035M; application is the sequential
bottleneck, not aggregate core availability.

Sampled C final known identities/replica 61,579/87,115/92,044;
D 61,669/87,357/95,572. All final uninstalled, conflict and identity
capacity-failure counts zero. Maximum retained peer body charge in
D sampled 1.85M 548,164,248 bytes (~523 MiB) against 1 GiB;
not an RSS measurement or safe reclamation proof. Keep identity,
consensus, limits and application window unchanged.

### Implementation, proof and tradeoffs

The original full `install_slot` and full-witness compact
`install_point_slot` and their existing specifications remain.
`src/v16_application.rs` adds a separately specified
`install_fast_point_slot` using the same verified ApplicationOrder,
cursor/slot limit, BatchId replay key, cardinality checks and
positional loop. `fast_point_installation` witnesses a complete
ordered state trace via `fast_point_steps`. `compact_view`
and `full_point_view` compare the result status, value **bytes**
(not allocation identity), logical change cardinality and response
entry cardinality. For specialized shapes the postcondition pins the
state transition and deterministic output independently, and also
requires agreement with every full outcome satisfying the existing
`application_step`. Thus the universal agreement is not the sole
contract and cannot make an arbitrary result correct by vacuity.
For unspecialized shapes it still witnesses an actual full verified
outcome and its original compact projection. No new trusted Vec
specification or ghost representation assumption is introduced.

**5a — exact Range.** The serving adapter invokes the new installer
instead of the old compact one. Only nonempty exact keys with
limit=1, keys_only=false, count_only=false take the new direct
path; empty exact keys, other limits, flags, intervals, prefixes,
and DeleteRange fall back to the full verified implementation.
`exact_point_read` uses the existing reviewed ByteIndex::get,
handles missing key (including scan budget zero), checks scan limit
then the full key/value/24-byte logical image charge even if
non-origin, and shares a value only for local delivery. No response
Vec, Entry, key clone, or remote value clone for that shape. Empty
values remain Some(empty). `exact_point_agrees_with_full`
derives agreement from exact singleton/empty matching, existing
range_success and range_error including the response-limit witness.
The read does not mutate any state. No changes to exact-count
semantics for general Range.

The Range-only code is independently available at
`28fab6e188749218ee6fbf4360dc433f2065e02a` on
`dev/v16b-range-specialize`. Its Put path still constructs full
changes using the 2c recycled scratch. This permits attributing
Range versus Put improvements separately. Check exact-revision
CI before using any candidate.

**5b — Put.** Extract the existing preflight into `prepare_put`,
shared by both full and specialized paths. It preserves the precise
original error order: empty key, revision counter, previous
change charge, requested previous response charge, version counter,
new + previous change charge. It returns the borrowed old entry
and authoritative new Stored with revision/create/mod/version
and value, proven against the abstract Put transition.
`commit_prepared_put` performs the one authoritative insertion
and revision update, shared by both. Full Put still constructs the
original previous Entry and Change before/after images, preserving
its existing output theorem and one-element Vec (or 2c recycling
when requested). `put_point` instead retains only the old value if
both prev_kv and keep_value are true, plus exact logical entry
and change counts. It needs no response Entry, before/after Entry,
change Vec, or previous-value share on non-origin. This applies to
origin too because the **experimental RC01/scalar point protocol**
returns only that value; no canonical reply or watch consumer is
activated. The same error checks run even when no output value
is retained. `put_point_model`, `put_point_view` and
`put_point_agrees_with_full` establish exact model/error and
projected-outcome agreement with the original `put_success` and
`put_error`; full logical changes are the original before/after
images, not new physical event objects. The new serving path no
longer carries a recyclable Put scratch (the full reference path
still does). Non-Put/Range fallback continues producing full
outcomes. A failed operation still occupies its original position,
does not mutate state, and does not truncate batch execution.
No logical request deduplication, watch delivery, transaction,
MVCC history or new replay rule is implied.

This is an intentional additional refinement of the existing
point adapter, not a replacement for full API semantics. In future,
watch/MVCC/durability consumers may need change images regardless of
origin. Use the full path or prove their own compact event
representation and credit accounting before activation; origin
identity alone must not determine whether events are needed.
The representation of Entry, Change, Applied, payloads and the
reviewed index remains unchanged. Full Put now crosses a preflight
helper boundary (compiler inlining/copy costs must be measured,
not assumed). The fast installer adds proof/code complexity and
a second verified dispatch path; the original is an independent
reference and differential test oracle. The new proof does not
claim global distributed trace refinement, a verified binary
normalizer, full etcd compatibility or durable linearizability.
No changes to the trusted six index forwarders/opaque iterator,
proof source lock, original reference proofs, wire/admission policy,
consensus, identity, queue bounds, or dependencies.

New tests: full, compact and specialized installers on the same
mixed histories and metadata snapshots; replay/empty/wrong slot,
batch-kind and oversize; exact hit/miss/empty key/value under scan
and response limits, both output ownership modes; Put with absent
and present keys, prev_kv and keep_value flags, response/change
bounds, revision and version exhaustion. New proof mutations target
exact hit count, scan limit, retained value, fast batch operation
position, missing Put commit, wrong change count, lost previous
value and inverted prev_kv. Existing 92 mutations retained (100
total on combined candidate, 96 on Range-only); update only the
fast-position mutation's anchor to match the final scratch-free
function. Require proof rejection, not parser/type failure.
No relaxed gate or waived negative control.

### Performance hypotheses and acceptance plan

The healthy-load busiest apply CPU is 418–449 ns/op; 350 ns
requires 68–99 ns less, 300 ns requires 118–149 ns less. At 2M
completed, 400/350/300 ns implies 80%/70%/60% of a core.
At the 2.05M offered 99%-delivery point (2,029,500 completions/s),
80% requires <=394.2 ns/op. At D sampled 1.85M, ~315 ns of
stage elapsed lies in installation + output; saving ~68 ns is
~22% of that elapsed cost, **not** a measured achievable CPU
reduction. Half the operations are exact reads; about two-thirds
are remote. Avoiding read Vec/Entry and remote refcount work and
Put physical change/previous images is a plausible lever; allocation
counts and hardware cycles have not been measured directly.
A new key still allocates its key and independent value owner;
B-tree lookup/insertion, normalization, batch result Vec,
payload allocations, and deterministic checks remain. The 64-key
working set is unusually hot. Do not extrapolate to larger keys,
range scans, 4KiB values, transactions or durable writes.
No new CloudLab result for 5a or 5b yet.

For initial probes run on node4 in separate detached committed
worktrees for the 2c checkpoint, Range-only commit above and
combined candidate (use the exact CI-green SHA). All retain the
same 2.2M controller cap and checked-in C/D suites. Run
`python3 experiments/run.py --replicas 3 --suite experiments/suites/v16-point-capacity-c.json`
and D equivalent. Dry-run first. C 1.3M/1.7M/1.85M/2.05M is
the primary acceptance configuration; D 1.85M/2.05M is capacity
diagnostic. Compare stages 3+4, synchronized thread CPU and
all correctness/pressure counters. For diagnostics repeat with
sample_every=128 (same suite except local sampling, no pool snapshot).
Keep raw archives, exact source and binary hashes and rotate the
three revision order for >=3 repetitions (prefer 5 headline).
Include prior 1.3M D-repeat regression and read/write/mixed/large
working-set controls; do not accept an optimization based only
on the 64-key point capacity trial. Respect retention caps before
extending duration. Initial target 2M completed with >=99% delivery,
p99 <=10 ms, <=80% busiest apply (<=400 ns/op at 2M; prefer
300–350), zero unexpected rejects/unknowns/outbound/future drops/
pool refusals and all exact-revision CI green; no changes to
previous 1.3M regression gates or canonical activation criteria.

## V16b.2c.5c–5d.1 — consuming value ownership and one reusable point buffer

### Checkpoint and new evidence

Preserve the combined Range/Put projection checkpoint
`a95a36259c6ba05cda8d4d4cf9d6b0982bcf3e26`: Rust 49946394671
and formal 49946394719 are green (130 Rust tests per debug/release
profile plus separate growth, 80 Python tests, 124 verified
application items, zero errors, 100 proof-rejected mutations,
unchanged seven reviewed index diagnostics, SMT/Coq and
541 etcd / 540 Rust / 24 resource-policy oracle cases).
Range-only checkpoint `28fab6e188749218ee6fbf4360dc433f2065e02a`
is green (120 verified application items, 96 proof mutations).
Neither is a full canonical transport or durable service acceptance.

The ten new trials used the same point protocol and capacity
configuration as above, with stage sampling and pool snapshots off.
C = 12 physical server cores / 6 peer workers; D = 16 / 8.
Three replicas, two generators, 16 lanes, consensus/transport batch
128/64, 384 clients, 50% writes, 64 keys of 4 bytes, 8-byte values,
1 s warmup + 1 s drain gap + 5 s measurement, thread profiling on.
Exact throughput from sum of client completions / 5; busiest apply
CPU ns/client completion = max apply thread CPU percent * 1e7 /
client completions/s. p99/p99.9 use the harness upper histogram bin
(10 us); CPU denominator is not synchronized replica execution count.
These are single short trials, not statistically qualified gains.

| Revision / setup | Offered ops/s | Completed ops/s | Delivery | p99 ms | p99.9 ms | Peak apply % | Apply CPU ns/op | All server CPU us/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 5a C | 1,300,000 | 1,299,621.2 | 99.97% | 5.65 | 8.59 | 51.8 | 398.6 | 13.849 |
| 5a C | 1,700,000 | 1,698,606.2 | 99.92% | 8.48 | 15.27 | 66.2 | 389.7 | 12.219 |
| 5a C | 1,850,000 | 1,848,779.2 | 99.93% | 7.01 | 12.65 | 72.2 | 390.5 | 11.534 |
| 5a C | 2,050,000 | 2,047,117.6 | 99.86% | 7.93 | 13.84 | 81.0 | 395.7 | 10.936 |
| 5b C | 1,300,000 | 1,299,513.4 | 99.96% | 5.12 | 10.10 | 44.6 | 343.2 | 13.570 |
| 5b C | 1,700,000 | 1,698,960.4 | 99.94% | 6.28 | 11.02 | 55.4 | 326.1 | 11.941 |
| 5b C | 1,850,000 | 1,849,054.8 | 99.95% | 7.04 | 11.22 | 59.6 | 322.3 | 11.408 |
| 5b C | 2,050,000 | 2,042,896.8 | 99.65% | 7.35 | 22.24 | 68.4 | 334.8 | 10.739 |
| 5b D | 1,850,000 | 1,846,668.0 | 99.82% | 6.30 | 13.42 | 58.0 | 314.1 | 11.692 |
| 5b D | 2,050,000 | 2,043,654.8 | 99.69% | 9.43 | 17.90 | 64.2 | 314.2 | 11.066 |

Raw archives (SHA-256 of compressed bytes):
- 20261217T010224Z-b638e256.tar.gz (5a C):
  `195a753e73f7d6ba2904d08125340c7907ad585795a2c1bd076c78ce3e3b9fad`.
- 20261217T010538Z-f10d4ce1.tar.gz (5b C):
  `0a4fbe69ae8bf5b24f1d369818e5033be1390cb4f02fe704141cf6f970d2a0e5`.
- 20261217T011242Z-c5650def.tar.gz (5b D):
  `814a9f977f1f581fbc7667153034ed5762e4c8d0ee5e5626af5aaf64ca63b83a`.

All ten manifests valid, intended committed revision/backend, matching
three server binary hashes within each deployment, no omitted thread
profiles or collection/cleanup errors, no unexpected rejected/unknown
operations, outbound/future drops or retained-pool refusals in observed
counters. Final applied/executed counts agreed per trial (not a state
equivalence proof). Combined C/D rebuilds did not have identical hashes
across deployments; no claim of reproducible builds. At 1.85M matched C,
449 -> 390.5 -> 322.3 ns (2c -> 5a -> 5b): 13.0%, then 17.5%,
28.2% overall less busiest apply cost. At 2.05M C, peak apply 94.4% ->
81.0% -> 68.4%; p99 16.57 -> 7.93 -> 7.35 ms. Both specialized C
trials deliver >99.6%, so the 0.2% difference in delivered throughput
does not establish a capacity regression. 5b meets all numerical C
minimums and the 350 ns engineering target in one trial. At D 2.05M,
442 -> 314.2 ns, p99 11.95 -> 9.43 ms, peak apply lag 65 -> 14,
future retained 355,480 -> 6,210, aggregate server CPU 11.00 ->
11.066 us/op: no corresponding system-wide CPU savings claim.
5a -> 5b C 2.05M pending 27 -> 14, apply lag 65 -> 15, future retained
11,241 -> 4,222, but unsent 10,859 -> 31,463, catch-up slots 101 -> 120,
p99.9 13.84 -> 22.24 ms. Repeated trials are needed to investigate
remaining tail and generator effects. 5b D maximum sampled retained
peer charge 612,340,100 bytes (~584 MiB), against 1 GiB. No safe
history GC, no RSS conclusion. Do not extrapolate to full etcd,
larger state or sustained load.

### 5c — explicit ownership transfer (separately measurable)

Previously Normalizer allocated an independent SharedPayload per Put,
borrowed it in Operation::Put, prepare_put cloned it into Stored,
and the normalizer dropped its temporary owner after the batch.
The clone/drop pair transfers ownership using two atomic refcount
updates even though the producer no longer needs that owner.
At 2M client ops/s, 50% writes, 3 replicas, about 3M such writes/s
across replicas would avoid about 6M updates/s (hypothetical work
count, not measured cycles; actual workload, replays and failures vary).

Add private PutInput::Borrowed / Owned. Both share the same existing
prepare_put and commit_prepared_put; as_slice/view preserves bytes,
into_owned proves the exact logical byte sequence. Borrowed input
shares only after successful preflight, as before. Owned input moves
the already independent SharedPayload directly into Stored after
preflight; on failure it drops instead. No change to Payload,
SharedPayload, weak pool tracking, value bytes, logical charge,
key ownership or index. No weakening of checks. Previous/returned
value owners still shared when needed; a delayed local reply must
survive overwrite/delete. Full and borrowed compact installers and
their original contracts are retained as references. Their public
borrowed Put semantics remain unchanged.

Add verified OwnedPoint, PointKey (validated command offsets or inline
four-byte scalar), PointAction (Get/Put owning value/Delete),
install_owned_point_slot and consuming batch loop. The point adapter
only has these exact legacy shapes (Put/Delete prev_kv true); no
canonical activation. PointKey::key_slice proves the returned key
bytes match its offset/inline model. point_matches relates each
original descriptor and immutable body to the corresponding original
borrowed Operation by exact key/value bytes and flags. owned_point_step
requires an actual matching operation witness and existing
fast_point_step, including its independently constrained state and
output and full outcome agreement. owned_point_steps witnesses the
ordered state trace and one result per original position.
owned_point_installation preserves the original cursor, log bound,
batch cardinality, replay key, and state/seen transitions; on invalid
envelope/replay/empty it leaves cells unchanged, on newly executed
batch it leaves every cell vacant. No new theorem about distributed
consensus or normalizer correctness: its precondition is populated
cells with in-bounds offsets into the supplied immutable command,
established by the actual serving parser/adapter, tested, not a
formally verified parser-to-kernel refinement. No external body or
assumption introduced. The loop takes each Option once in order
and proves the untouched suffix and vacant prefix. A mutable slice
rather than Vec prevents changing allocation/cardinality during install.
All operation errors occupy a position and continue execution; old
terminal adapter error policy unchanged. Replay leaves descriptors
owned until adapter cleanup. Existing request validation before
installation is not bypassed.

The intermediate 5c control `d41e6f002cec37b79e921ff7029fdb9addc66247` on
dev/v16b-move-values preserves the
two-vector architecture: drain the reused descriptor Vec into an
owned operation Vec (one fresh vector per nonempty batch), moving
values, then consume that slice. This changes descriptor representation
and drop timing as well as reference counts; it is not an isolated
hardware instruction benchmark. No unsafe/lifetime erasure, new
dependency, wider TCB or pooled command-body pinning.

### 5d.1 — eliminate the second normalization vector

In src/runtime/v16_point.rs the Normalizer directly prepares
Vec<Option<OwnedPoint>> with capacity MAX_BATCH, reused across
slots. No Point/Key adapter type, drain conversion or separate
operation Vec. Same RC01 Reader and full trailing/count/tag/size
validation, policy fields and scalar count check. Only after complete
preparation success is the same owned installer called with the
current immutable body. Failed preparation clears all partially
prepared descriptors and drops their independent value owners; a
valid prefix is never installed. The reused vector is cleared
after execution or replay and before the potentially blocking reply
enqueue; no borrowed slice of a previous body remains. Stage 0
covers normalization, stage 3 installation and per-op projection,
stage 4 result processing and remaining owner disposal; shape sampled
before consumption (same fields, not an allocation counter).
The compact result Vec and local reply Vec remain; each nonempty
independent Put still normally allocates Vec bytes plus Arc header/
Payload. This is not a zero-allocation application or new RSS bound.

Tradeoffs: Option cell/tag and offset fields occupy space and require
taking each cell, but reuse removes one allocation and descriptor
conversion pass per batch and moves instead of copying/refcounting.
Clearing consumed cells retains the bounded descriptor allocation.
Values now drop on failed operation earlier and old values may be
released earlier on non-origin overwrite; both can affect allocator
behavior/cache/timing. Original full API is kept; no separate
authoritative map. In-place slice iteration is deliberately simple
rather than unsafe drain/lifetime tricks. No performance claim for
5c or 5d.1 yet. At full batches of 128, 2M completions/s implies
roughly 15.6K batch-vector allocations per replica per second
(~46.9K cluster) potentially avoided, not a measured allocation rate.
Actual batch mix includes partial, empty and replayed batches.
Read-only gains may be modest; writes still pay per-value allocations,
B-tree lookups and key sharing, checks and previous reply owners.
250 ns/op is exploratory, not a new approved acceptance threshold.
At 250 ns, theoretical application utilization at 2M = 50%;
end-to-end capacity may instead be limited by peer/ordering/client IO.

Tests: matched borrowed and consuming mixed histories with both
reply modes, scalar/binary alias, empty/4096B values, limit errors,
slot/replay/empty/oversized envelopes, metadata snapshots, occupied/
vacant input cells; weak-owner lifetime of moved values and delayed
replies after overwrite/delete; failed Put drops its temporary
owner. Runtime max-batch pointer/capacity reuse through install,
replay and malformed trailing byte and empty command. Existing
100 formal negative controls retained plus wrong owned prev_kv,
wrong consuming position, wrong scalar key bytes, wrong owned
value bytes, wrong binary slice range. All must be proof rejections,
not parse/type failures. Ownership tests establish logical behavior
and lifetimes, not measured atomic instruction counts.

### Updated V16b.2c roadmap and qualification

- 2c.1–4: green experimental checkpoint 3a17ed2 (compact materialization).
- 2c.5a: green Range-only 28fab6e1.
- 2c.5b: green a95a3625; numerical 2M/350 ns C target observed once.
- 2c.5c: move value ownership; separate intermediate control.
- 2c.5d.1: one reused descriptor/operation vector, current candidate.
- 2c.5d.2: separately approved, verified application-specific
  inline values after representation sizing and allocation/cache
  experiments. Do not globally change SharedPayload (transport
  weak-owner/backing-capacity tracking). Select threshold using
  0/1/4/8/16/32/64/256/4096 bytes and 64/1K/16K/131K keys,
  mixed inline/heap overwrites, limits, error/empty semantics.
- 2c.5d.3: if needed, inline reply ownership through delayed/
  partial writes; no weakening of resource reservations.
- 2c.6: repeat/rotate matched trials, read/write/mixed/large-keyspace
  controls, D-repeat regression, independent review and freeze.
  Then V16b.3 op-specific reservations/exact-size encoding
  and full transport, not new consensus/trust or unsafe reclamation.

Benchmark separately the 5b, 5c and 5d.1 exact CI-green commits in
detached worktrees with the same checked-in C (primary) and D
(diagnostic) suites. No controller limit or configuration change.
Start with one C sweep and compare 1.3/1.7/1.85/2.05M; optionally
D. Collect raw hashes and manifests, check all counters and
thread CPU, stage 3+4 together if sampling; use 3 rotated
repetitions (prefer 5 headline) before accepting. Do not increase
retention budgets/duration blindly. Repeat the existing five-arm
1.3M D-repeat and wider workload/mix controls. Previously approved
1.3M regression gates and 2M C acceptance still apply: >=99%
delivery, p99 <=10 ms, busiest apply <=80%, no unexpected rejection/
unknown/drop/refusal, all exact revision proof and Rust gates green.
350 ns/op target now observed; 300 preferred, 250 exploratory.
No new performance result claimed. No inline value change in this
candidate. Review proof contracts and actual runtime refinement
before considering the milestone fully accepted.

## V16b.2c.5d.2 — application-local inline storage (candidate)

### Current measured checkpoint (5c and 5d.1)

Freeze `d41e6f002cec37b79e921ff7029fdb9addc66247` (ownership
only) and `5a8fcd1f9abde547f950bd29aca1e3e85e396f02` (combined
one-buffer path) as independently benchmarkable green revisions.
Rust/formal runs 49954367714/49954367755 and
49954379247/49954379209 respectively passed: 132 Rust tests per
build profile plus growth, 80 Python tests, 132 verified application
items, zero errors, 105 mutations rejected as proof errors, same
seven reviewed index diagnostics, SMT/Coq and original oracle.

Re-audit of the ten new five-second trials (same C/D settings,
64 keys, 4B key / 8B value, 50% writes, no point-stage or pool
sampling) gives the following exact summary. CPU ns/op is busiest
apply worker's measurement-window CPU divided by client completions/s,
not synchronized application execution counts. All server CPU/op
sums all covered server thread CPU. Latencies are histogram bins.

| Revision/setup | Offered ops/s | Completed ops/s | Delivery | p99 ms | p99.9 ms | Peak apply % | Apply CPU ns/op | All server CPU us/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 5c C | 1,300,000 | 1,299,532.8 | 99.96% | 5.29 | 8.89 | 43.8 | 337.1 | 13.587 |
| 5c C | 1,700,000 | 1,699,369.4 | 99.96% | 5.30 | 8.50 | 54.6 | 321.3 | 11.907 |
| 5c C | 1,850,000 | 1,846,322.6 | 99.80% | 8.94 | 15.96 | 59.8 | 323.9 | 11.382 |
| 5c C | 2,050,000 | 2,046,955.0 | 99.85% | 7.01 | 13.88 | 64.4 | 314.7 | 10.827 |
| 5d.1 C | 1,300,000 | 1,299,465.0 | 99.96% | 4.47 | 7.95 | 41.0 | 315.5 | 13.337 |
| 5d.1 C | 1,700,000 | 1,697,177.4 | 99.83% | 5.84 | 14.24 | 51.0 | 300.5 | 11.895 |
| 5d.1 C | 1,850,000 | 1,849,132.2 | 99.95% | 6.40 | 11.14 | 57.2 | 309.3 | 11.366 |
| 5d.1 C | 2,050,000 | 2,041,184.2 | 99.57% | 9.82 | 18.01 | 62.6 | 306.7 | 10.679 |
| 5d.1 D | 1,850,000 | 1,848,924.8 | 99.94% | 5.72 | 9.53 | 53.6 | 289.9 | 11.636 |
| 5d.1 D | 2,050,000 | 2,048,494.4 | 99.93% | 7.61 | 11.47 | 59.6 | 291.0 | 11.015 |

Raw archive SHA-256:
- `20261217T020301Z-8f8e652f.tar.gz` (5c C):
  `fdf6a1ce0d5b828d19e0535382a4cd490fa0781c0e9f868731181a1c5834d2b8`.
- `20261217T021007Z-86562702.tar.gz` (5d.1 C):
  `defa5ee80a808124a147bbf9c88a80aa2abaa408c6901d26adcde4bccdf4c1a7`.
- `20261217T022103Z-07b957f1.tar.gz` (5d.1 D):
  `7f42c194bfa400da72e0cf4390708cfc723408bdf354d72561a666a77b3e5427`.

All ten valid, complete, expected commits/backend, within-deployment
binary hash agreement, no omitted threads, collection or cleanup
errors; zero unexpected rejections/unknowns/outbound/future drops/
retained-pool refusals in observed counters. Final replica counts
match, not proof of state equivalence. Matched C 5b -> 5c -> 5d.1
cost (ns/op) 343.2 -> 337.1 -> 315.5 at 1.3M; 326.1 -> 321.3 ->
300.5 at 1.7M; 322.3 -> 323.9 -> 309.3 at 1.85M; 334.8 -> 314.7
-> 306.7 at 2.05M. Ownership alone variable (-0.5% to ~6%
reduction), one buffer more consistently reduces cost (~2.5–6.5%
incremental); combined ~4–8.4%. 5d.1 C at 2.05M still meets the
numerical minimums, but p99 increased 7.35 -> 9.82 ms despite
apply lag 15 -> 8 and pending 14 -> 15, future retained 4,222 ->
8,198, catch-up slots 120 -> 77, unsent 31,463 -> 40,250
(34,304 pool misses). Do not infer tail improvement from CPU.
5d.1 D at 2.05M: versus 5b D, throughput 2,043,655 -> 2,048,494,
apply 314.2 -> 291.0 ns (-7.4%), p99 9.43 -> 7.61 ms (-19.3%),
p99.9 17.90 -> 11.47 (-35.9%), aggregate 11.066 -> 11.015 us/op;
future retained 6,210 -> 3,207, catch-up slots 95, pending 15,
lag 19, unsent 3,224 (1,664 pool misses). Busiest client worker
~72.1%, busiest lane ~48.4%, peer ~46.8%, average allocated
server utilization ~47%. The application is not saturated.
Highest sampled retained peer charge 621,102,294 B (~592 MiB)
against 1 GiB. No safe reclamation or RSS claim. ~48% lower
application cost from the original ~559 ns/op, but this selected
comparison crosses resource configurations. No statistically
qualified or sustained throughput gain yet.

### Design and proof

Use an initial **8-byte** inline capacity, including lengths zero
through eight (not just the benchmark's 8-byte shape). This is
an engineering candidate, not an empirically established optimal
threshold. The pinned Rust 1.99.1 x86-64 layout diagnostic on
aec4b6655d8e4290a1dae8b15bebf1151a3cd9f2 (Rust run 49962519627)
reported actual SharedPayload 8 B, InlineValue 9 B,
StoredValue 16 B, Stored 40 B, descriptor cell 40 B,
Entry 48 B, PointResult 24 B, Stored alignment 8 B.
Comparable layout-only records: heap 32 B, 8-byte inline 40 B,
16-byte inline 48 B, 32-byte inline 64 B (value enum sizes
16/24/40 B respectively). The 8-byte choice adds 8 B per
Stored compared to the old heap record (+25% record size,
not +25% whole index memory); for 131072 keys that field
difference is ~1 MiB before node/layout effects. It avoids
the larger record costs of the other capacities, but does not
prove optimal performance. Cache effects and larger values
need matched experiments. The representation is local to the verified
application file. No changes to global Payload/SharedPayload,
retained-body pool, the six reviewed index functions/opaque
iterator, protocol, policy, byte limits, application order,
wire or dependency versions.

`InlineValue` is a fixed array with a private, exhaustive
nine-state length enum. Every representable length is in bounds.
Verified construction copies exact input bytes; proof of the
slice projection and conversion to the existing shared result
proves byte equality and preserves zero-length presence.
`PointAction::put_bytes` proves the negotiated limit rejection,
exact accepted bytes, and selection at the inline boundary.
For >8B the old independent SharedPayload allocation/move path
remains. The point normalizer uses this constructor for RC01 and
scalar values before installation; offsets, complete validation,
body identity, one reusable vector, occupied/vacant cells and
terminal error handling are unchanged. `StoredValue` contains
either inline bytes or a shared independent heap owner. The
existing PutInput::Borrowed/Owned path remains heap-backed;
canonical borrowed Put therefore continues to share the original
payload, rather than imposing extra conversion costs. The
experimental consuming PutInline path moves inline bytes into
Stored through the same verified prepare_put and commit_prepared_put.
This permits mixed inline and heap values in the same authoritative
index, with one logical byte model.

The heap/Get/Delete cases retain their existing matching borrowed
operation witness and fast_point_step relation. Inline Put uses
the exact same abstract Put state/error/response projection as
the existing fast path (prev_kv true), and must agree with every
full application outcome for a matching borrowed Put. It
independently constrains state, policy and result, rather than
inventing a ghost SharedPayload allocation to witness the inline
bytes. Original full, borrowed and compact installer contracts,
state-trace and cell-lifecycle conditions remain. No new proof
bypass, trusted specification or source audit exception. An
initial type-invariant attribute was rejected by the existing
source audit; the structurally bounded length replaces it, not
the audit. No global distributed refinement or verified parser
claim.

### Resource accounting and tradeoffs

No physical heap owner is allocated for a small **input** or
stored value on the point path, and no reference count is needed
for copying that stored inline value. Large owners still move
directly. The current `Entry`, `Applied`, `Change`, `PointResult`
and reply interfaces are intentionally unchanged: when a full
image or a local reply needs inline bytes, materialize an
independent SharedPayload of exactly those bytes; non-origin
exact reads/puts do not materialize it. Empty values remain
present. This preserves canonical output representation and
resource limits, and avoids any new retained-command pinning.
Existing response/change checks still charge logical key/value
bytes plus 24-byte metadata, including non-origin preflight.
The canonical reservation implementation and its size_of-based
output accounting are unchanged; canonical transport is not
activated. Inline storage enlarges the per-record/descriptor
footprint, not negotiated command size or output cardinality.
The vector is bounded by MAX_BATCH cells, the B-tree by actual
keys, not a new physical RSS guarantee. No reduction to any
credit reservation or configured byte budget is justified.

At 2M client ops/s, 3 replicas and 50% writes, the potential
avoided input allocations are ~6M/s (two per nonempty small Put),
but current local hits/previous replies can add two allocations
each to materialize inline bytes into the existing reply type.
If almost all operations yield a nonempty local value that can
mean ~4M new allocations/s, giving ~2M net rather than 6M.
Actual sizes, presence, allocator and reply mix matter; no
allocation counter or measured CPU saving yet. Read-only with
populated inline state can regress because all local hits now
copy; heap-only workloads can regress from wider B-tree records.
The proposed 5d.3 inline reply path may address this, but is
not included here. Do not accept 5d.2 on headline alone. Keep
the 5d.1 rollback checkpoint and test read/write/mixed and
large-state workloads before freezing a threshold.

### New evidence and reproducible diagnostics

New differential tests exercise all selected lengths including
zero, 7/8/9 boundaries, larger values through 4096, exact
accepted/rejected value bounds, full Range projection and
full Put/DeleteRange after inline population, mixed overwrites,
delayed replies, both origin modes, exact state/metadata,
revision/version and response/change-limit errors. Existing
owned history includes inline/heap transitions and replay; runtime
point normalization asserts both variants. Five new proof
mutations target corrupt copied bytes, wrong length, bypassed
limit, incorrect threshold, and lost previous semantics on inline
Put (retain 105 old, total 110). Require genuine proof rejection.
The existing byte-index source audit and original proof gates
remain unchanged. The Rust workflow adds only a layout and
kernel diagnostic smoke; no elapsed time acceptance gate.

Layout: `cargo test --locked --release --lib inline_value_layout_diagnostic -- --nocapture`.
Kernel diagnostic (same consuming kernel with heap control
and inline constructor, fully prepopulated keys, 128 ops/block,
16 warmup blocks, 1/3 origin batches, timing includes descriptor
construction, install, result disposal, excludes initialization,
transport/consensus; elapsed not CPU):
```sh
RABIA_INLINE_DIAG_KEYS=64 RABIA_INLINE_DIAG_VALUE_BYTES=8 \
RABIA_INLINE_DIAG_BLOCKS=1024 RABIA_INLINE_DIAG_WRITE_PCT=50 \
cargo test --locked --release --lib inline_value_kernel_diagnostic -- --ignored --nocapture
```
Set RABIA_INLINE_DIAG_REVERSE=1 to run the inline arm first;
repeat on dedicated cores, rotate revisions/runs, sizes
0/1/4/7/8/9/16/32/64/256/4096 and keys 64/1024/16384/131072,
write mix 0/50/100. Avoid 131072*4096 on insufficient-memory
nodes (~512 MiB raw values plus metadata/backing overhead).
Heap control inside the candidate still uses the new enum
layout, so cross-revision runs are necessary to isolate cache
and size effects. The layout analogs do not measure actual
16/32-byte candidate performance. The first 512-op CI smoke
reported 110.32 ns/op heap vs 91.06 inline, much too short
for performance attribution; no timing-based CI threshold.
The expanded smoke (b4a83b05e9584f4c5fa0f2c6d9fa67e684995ec0,
Rust run 49963034549, pinned toolchain) used 131072 operations
per arm, 64 prepopulated keys, 8-byte values, and reported:

| Write mix | Heap control elapsed ns/op | Inline elapsed ns/op | Inline / heap cost |
|---|---:|---:|---:|
| 50% | 117.62 | 120.53 | +2.5% |
| 0% | 53.24 | 78.38 | +47.2% |
| 100% | 155.59 | 150.55 | -3.2% |

For read-only the inline arm ran first; for the other mixes heap
ran first. These are one short CI observation per mix, not
CloudLab CPU measurements, and both arms use the new record
layout. The measurements are consistent with the extra physical
local-reply allocation cost; they do not isolate the allocator
or prove causality. **No demonstrated performance win for 5d.2
alone.** Do not freeze the representation as a performance
checkpoint or skip the read-hit regression. 5d.3 should
be separately evaluated to eliminate that conversion, then
compare the combined implementation against green 5d.1 across
working sets and sizes. If those results do not justify the
wider record, retain 5d.1 or reconsider capacity. The 250 ns
goal is exploratory.

After exact-revision CI is green, run C and D capacity suites
unchanged; compare to 5d.1 on matched hardware with rotated
repetitions. For wider controls generate cases from
v16-point-capacity-c.json varying keys, value_bytes, write_pct
and offered_ops_s; use <=400K for small value diagnostic
controls, much lower for 256/4096B (e.g. 100K/10K), check
retention bounds and dry-run before deploying. Read-only
CloudLab starts empty and therefore measures misses; use
prepopulated kernel diagnostic for true read hits. Keep original
regression thresholds; 250 ns/op remains an exploratory
application-only target. 5d.2 is not a measured CloudLab
speedup or threshold selection yet. Next: 5d.3 if needed
for inline replies, 2c.6 complete regression and independent
review, then V16b.3 and full transport.

## V16b.2c.5d.3 — owned inline point replies (candidate)

### Measured 5d.2 checkpoint and the reason for this increment

Preserve green `5a8fcd1f9abde547f950bd29aca1e3e85e396f02`
(5d.1 performance baseline) and
`46d45c78b95399f703f94efc0e360d76cd6498b3` (5d.2 inline
storage experimental baseline). The latter's exact Rust/formal
runs 49963474799/49963474808 both succeeded: 142 verified
application items, zero errors, all 110 proof mutations rejected,
seven reviewed index diagnostics unchanged, original SMT/Coq,
Rust and etcd differential oracle. No production claim.

The 5d.2 Set C archive
`20261217T030327Z-0789783c.tar.gz` has compressed SHA-256
`f011f6434d45a0406c8e97a9cbd99245cb2a4d26af386eca62c3f010f09337cc`.
All three server binary hashes are
`cfdb25487d9fdda3fd4b0f89673b0f7d44b340fa38118acbdb0502f1935b9915`.
Four five-second point trials, same C allocation and 4B keys /
8B values, 64 keys, 50% writes, 3 replicas, 2 client hosts,
12 allocated server cores, 6 peer workers, 384 clients, stage
and pool sampling off. Throughput is sum of measured completions/5;
busiest apply ns/op is max thread CPU percent * 1e7 / completions/s
(not synchronized application executions); aggregate server CPU/op
sums all covered server thread CPU. Histogram upper bins 10 us.

| Offered ops/s | Completed ops/s | Delivery | p99 ms | p99.9 ms | Busiest apply % | Apply CPU ns/op | All server CPU us/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1,300,000 | 1,299,581.8 | 99.9678% | 4.64 | 7.78 | 43.8 | 337.03 | 13.923 |
| 1,700,000 | 1,699,199.6 | 99.9529% | 6.13 | 11.87 | 54.6 | 321.34 | 12.075 |
| 1,850,000 | 1,848,922.0 | 99.9417% | 7.70 | 11.57 | 58.6 | 316.96 | 11.495 |
| 2,050,000 | 2,047,987.0 | 99.9018% | 6.94 | 11.28 | 64.6 | 315.44 | 10.895 |

Recomputed directly from the archive. All four valid and
complete, no collection/cleanup errors, omitted threads,
unexpected rejected/unknown operations, outbound/future drops
or retained-pool refusals observed. Final replica execution/
slot counts match (at 2.05M, 12,274,520 / 148,746).
That is not a state-equivalence proof. Compared with 5d.1 C,
busiest apply CPU cost increased 315.5 -> 337.0 ns at 1.3M
(+6.8%), 300.5 -> 321.3 at 1.7M (+6.9%), 309.3 -> 317.0
at 1.85M (+2.5%), 306.7 -> 315.4 at 2.05M (+2.8%).
At 2.05M, p99 9.82 -> 6.94 ms, p99.9 18.01 -> 11.28,
unsent 40,250 -> 5,528, pool misses 34,304 -> 960, future
retained 8,198 -> 578, peak apply lag 8 -> 30, aggregate
CPU 10.679 -> 10.895 us/op. Single repetitions cannot
attribute latency/pressure changes to the representation.
Maximum sampled retained peer charge approximately 562 MiB
against 1 GiB; not RSS or safe history reclamation evidence.
5d.1 remains the measured efficiency baseline (~291 ns/op
on D at 2.048M), not superseded by 5d.2.

Owner's node4 populated-kernel run from the 5d.2 detached
worktree, Cargo +1.99.1, 64 keys, 8-byte values, 8192 blocks
of 128 = 1,048,576 operations per arm, heap first for each
mix, same widened layout, one-third origin batches:

| Write mix | Heap ns/op | Inline ns/op | Inline cost delta | Earlier CI delta |
|---|---:|---:|---:|---:|
| 0% | 77.08 | 107.83 | +39.9% | +47.2% |
| 50% | 178.14 | 174.28 | -2.2% | +2.5% |
| 100% | 238.76 | 199.03 | -16.6% | -3.2% |

Command (node4 shell may lack Cargo on PATH; do not install
an unpinned distro toolchain):
```sh
for mix in 0 50 100; do
  RABIA_INLINE_DIAG_KEYS=64 RABIA_INLINE_DIAG_VALUE_BYTES=8 \
  RABIA_INLINE_DIAG_BLOCKS=8192 RABIA_INLINE_DIAG_WRITE_PCT=$mix \
  "$HOME/.cargo/bin/cargo" +1.99.1 test --locked --release --lib \
    inline_value_kernel_diagnostic -- --ignored --nocapture
done
```
All three tests passed. These are elapsed single-process
diagnostics, not exclusive application CPU or allocation
counts; order/frequency/cache may affect timings. Both
environments show a substantial populated-read regression,
write-only improvement and roughly neutral mixed cost.
Consistent with extra materialization of local inline replies,
not proof of causality. 5d.2 correctness passes, performance
acceptance does not. No further capacity sweep needed to
justify testing owned inline replies.

### Implementation and scope

`PointResult.value` now owns `Option<PointValue>`:
Inline(InlineValue) or Heap(SharedPayload). Absence is None;
present empty is Some(Inline with length zero), not None.
The bounded 0..8 representation from 5d.2 is reused as a
copyable immutable value. No borrowing into B-tree storage
and no new allocation for copying inline data. The verified
StoredValue::share_point proves exact byte equality and
preserves the storage variant; exact read and Put previous
projection use it only when keep_value/prev_kv demand the
output. Heap replies share the existing independent owner.
Non-origin still executes every original limit check but
does not retain a value. All original state, error, cursor,
cell-consumption, ordering and cardinality obligations remain.
`compact_view` compares logical bytes with the existing
full outcome contract. The original full-witness compact
fallback still moves the same heap owner out of full images
(the old equality contract is lifted into the Heap variant).
DeleteRange and nonspecialized operations still materialize
full images; no new Delete specialization. Full Entry/Change/
Applied and borrowed canonical Put remain unchanged.
No new assumptions, invariant attributes, trusted bodies,
unsafe, audit exceptions or new protocol proof claims.
Two added proof mutations check corrupt inline reply bytes
and preserving correct bytes but materializing heap rather
than inline; existing 110 retained (112 total).

`binary::AppliedValue` distinguishes the old legacy Blob
and the new point-owned result. The point adapter moves it
through ReplyWork::Applied, existing verified positional
pair_replies, oneshot and ready-prefix writer. Both scalar
and RC01 encoding read the owner's slice; no intermediate
SharedPayload conversion or new output wire format. The
verified PointValue slice contract preserves exact byte
projection; the runtime bridge and asynchronous writer are
still executable/tested rather than a complete end-to-end
verified codec or global delivery theorem. Legacy store,
Blob, registration pairing and actual writer are unchanged
except new tests. The writer borrows from owned pending
replies only while flushing, holds the owners until all
short writes finish (or connection error drops them),
does not wait for a later pending position with ready replies
buffered, and keeps the existing 64-owner / 128-iovec limit
and 64 KiB soft target. No mutation of index bytes can
invalidate a delayed reply.

### Accounting, risks and acceptance

No negotiated logical byte charges, reply budget, retained
pool, admission credits, queue lengths or protocol limits
are changed. Inline point output no longer allocates a
heap owner for 0..8 bytes; larger values still share existing
backing. The canonical reply reservation types, Entry and
Change sizes remain unchanged, and canonical serving is
inactive. The existing point protocol counts input bytes
and operation positions, not complete physical RSS or an
end-to-end output reservation theorem. The pinned x86-64 Rust layout diagnostic (f1306034323c3e3123c8fc99e733010244eef3a8,
Rust run 49967596183) reports PointValue and Option<PointValue>
16 B each, PointResult 32 B (previously 24 B), AppliedValue
32 B, equal to the original Option<Blob> 32 B. Thus the
queued reply cell does not widen on this toolchain; the
compact result adds 8 B/operation, or 1024 B per full
128-op batch before allocator overhead. No added queue slots
or claim of portable Rust enum layout. Do not reduce credits
or call this an RSS bound.
The 5d.2 40B Stored layout is unchanged. Added variant
dispatch may affect heap/legacy performance; measure both.
The representation is application-local, not a transport
payload or weak-retention change. Full images still allocate
for inline values when genuinely required. Future canonical
watches/MVCC/durability will need their own accounting
and consumer contracts.

Theoretical avoided reply allocations: up to ~4M/s at
2M completions/s when every local reply is a nonempty inline
hit (two allocations per previous conversion). Combined with
up to ~6M/s avoided Put input allocations under the earlier
3-replica 50%-write workload, this removes that conversion
tradeoff, not measured allocations/cycles. Copying nine
bytes, variants, cache locality and result vector size may
still cost more than sharing a heap value on some workloads.
250 ns/op remains exploratory, 5d.1 rollback available.
No new CloudLab result for 5d.3 yet.

Preliminary pinned-toolchain CI kernel diagnostic on
f1306034323c3e3123c8fc99e733010244eef3a8 (Rust run 49967596183;
tests and diagnostic passed, formatting/Clippy still needed
correction at that revision), 64 populated keys, 8-byte values,
131072 ops/arm, 1/3 origin:

| Write mix | 5d.3 heap ns/op | 5d.3 inline ns/op | Inline / heap cost | 5d.2 CI inline / heap |
|---|---:|---:|---:|---:|
| 0% | 55.90 | 57.96 | +3.7% | +47.2% |
| 50% | 119.86 | 93.76 | -21.8% | +2.5% |
| 100% | 156.21 | 124.93 | -20.0% | -3.2% |

Read-only inline ran first, other mixes heap first, as in
5d.2 CI. This preliminary within-revision comparison shows
a much smaller read-hit penalty and a meaningful mixed/write
improvement after removing response conversion. Both arms use
the same widened Stored and PointResult layout. This is one
short CI observation per mix, not allocator telemetry, not
a controlled comparison across machines, and not distributed
application CPU or a claim of reaching 250 ns/op. Repeat on
node4 in both orders, then run matched C/D and wider controls
against the actual 5d.1 baseline.

Tests use actual consuming installer Get/Put previous and
Delete, empty/all lengths 0..8, 9 and 4096, both origin
modes and delayed replies through overwrite/delete; compare
logical bytes/status/count/metadata to full results (not
physical representation tags). Actual reply adapter tests
exercise positional pairing, oneshot, scalar 8B decoding,
presence, ready-prefix flushing while later replies pending,
and exact mixed inline/heap RC01 frames including short
writes and large values. Original writer and all existing
proof, oracle and runtime tests retained.

After exact-revision CI is green, repeat the above node4
diagnostic with both arm orders (RABIA_INLINE_DIAG_REVERSE=1),
then matched C and D suites unchanged. Compare 5d.1,
5d.2 and 5d.3, including aggregate server/peer/reply/client
CPU not only application, full throughput/tail/pressure
and correctness counters, all raw manifests and hashes.
Prepopulated kernel 64/1024/16384/131072 keys, values
0/1/4/7/8/9/16/32/64/256/4096, 0/50/100% writes.
Use larger-keyspace and heap-only distributed controls at
safe offered rates, legacy baseline and existing D-repeat.
Retain 5d.1 if the combined candidate does not justify the
wider record or violates regression gates. No benchmark-
specific semantic changes or acceptance on a single trial.
Then 2c.6 repeated rotated performance qualification and
independent proof/runtime review; V16b.3 reservations and
full canonical transport remain next architectural work.

## V16b.2c.6 — qualification plan (not acceptance)

Keep exact experimental candidate 23e6471dc37209ef215609d268e6774e5b6439cd
and baselines 5d.1 5a8fcd1f9abde547f950bd29aca1e3e85e396f02,
5d.2 46d45c78b95399f703f94efc0e360d76cd6498b3. The candidate
differs from fully green code fb0b3fd40b2c9bb335e48cc4211b6e1c34e910c8
only in README (Rust 49967732567, formal 49967732613); exact
candidate formal 49968025872 passed 147 verified application
items, zero errors, 112 proof mutations, original seven index
diagnostics and SMT/Coq. The README-only commit did not trigger
the path-filtered Rust workflow.

New 5d.3 raw archives (SHA-256 of compressed bytes):
- 20261217T034408Z-195ae6c9.tar.gz (C):
  830b32e978780084aa567ab3bebdd2ec38e88c39f844f98746f2286b3f0a9a48
- 20261217T034759Z-5a3dc4bd.tar.gz (D):
  2c42dc653297c0ede3b33768e5e8f8a20198982e9edeadcecccc9e1ae18b5886

Server binaries match within each deployment: C
af43c2e18c2abfb43ac5183cae14d478d179c83f2fa85faec62e63bb6c9cee2c,
D 093f939bd7928d549dc9bcf132d7d03ded95eef12d0d3860d156374695c31033.
Six valid complete trials, no collection/cleanup errors or omitted
threads; zero observed unexpected rejection/unknown/drop/refusal,
matching final execution/slot counts (not a state-equivalence proof).
Same 5s C/D settings as previous, 64 keys, 4B key/8B value, 50% writes.

| Setup | Offered | Completed/s | p99 ms | p99.9 ms | Peak apply % | Busiest apply ns/op |
|---|---:|---:|---:|---:|---:|---:|
| C | 1,300,000 | 1,299,520.0 | 4.88 | 7.68 | 30.6 | 235.5 |
| C | 1,700,000 | 1,698,955.2 | 6.02 | 11.62 | 34.8 | 204.8 |
| C | 1,850,000 | 1,846,338.0 | 6.56 | 12.81 | 37.4 | 202.6 |
| C | 2,050,000 | 2,047,843.6 | 7.00 | 12.47 | 41.8 | 204.1 |
| D | 1,850,000 | 1,848,665.6 | 6.04 | 11.48 | 37.0 | 200.2 |
| D | 2,050,000 | 2,048,901.4 | 6.50 | 9.45 | 40.8 | 199.1 |

At C 2.05M, busiest apply cost 306.7 -> 204.1 ns vs 5d.1
(-33.4%), 315.4 -> 204.1 vs 5d.2 (-35.3%). Aggregate CPU
10.679 -> 10.231 us/op vs 5d.1. D 2.05M 291 -> 199.1 ns
(-31.6%), aggregate 11.015 -> ~10.52 us/op. D p99 7.61 ->
6.50 ms, p99.9 11.47 -> 9.45; at 1.85M both tails slightly
worse, not a universal latency claim. C at 1.7M pending 105,
future peak 1021, catch-up 307 slots; recovered with zero
observed drops. Max sampled retained peer charge 620,671,777 B
(~592 MiB) vs 1 GiB. Client generator ~72% busiest worker,
peer/consensus worker cost now exceeds apply at C peak. No
sustained throughput or safe GC conclusion.

Node4 kernel diagnostic, 1,048,576 operations per arm per order,
64 prepopulated keys, 8B values, one-third origin:

| Write mix | Heap first heap/inline ns | Inline first heap/inline ns | Mean heap/inline ns | Relative cost |
|---|---|---|---|---|
| 0% | 78.69 / 68.35 | 72.34 / 76.63 | 75.515 / 72.490 | -4.0% |
| 50% | 177.80 / 127.35 | 173.74 / 134.57 | 175.770 / 130.960 | -25.5% |
| 100% | 238.56 / 153.02 | 239.28 / 161.71 | 238.920 / 157.365 | -34.1% |

Read-only direction varies by order; previous ~40% regression
not reproduced. Mixed/write benefits persist in both orders.
These are elapsed local kernel diagnostics, not exclusive CPU
or allocator telemetry. Both arms share the candidate layout.

### Overnight qualification

Run on node4 with the existing apt5 three-replica topology.
No changes to topology, controller cap, protocol, policy, proof
or resource limits. New driver experiments/v16_2c6.py pins the
actual measured code commits and does not benchmark its own
documentation/harness commit. Use fresh processes per 5s trial;
do not extend individual durations or raise budgets because
the retained log/history is not safely reclaimed. The default
staged sequence is headline historical five-arm D-repeat (5 reps),
matched C/D (3 full sweeps per arm plus 2 peak-rate sweeps),
prepopulated kernel (5d.2 and 5d.3, both measurement orders,
0/50/100% writes, value boundary/size and keyspace controls),
matched distributed shape/mix controls (3 reps), then the
remaining eight D-repeat workloads (3 reps). Rotate arm order
and use matched seeds in custom distributed trials; the historical
driver preserves its existing rotation and sampling rules.
Sequential deployment only. Logs and raw archives are retained.

```sh
python3 experiments/v16_2c6.py --dry-run
python3 -u experiments/v16_2c6.py
```

Use --stage headline --stage capacity --stage kernel --stage controls
to defer the broad historical matrix if necessary. --stage history
runs the remaining original D-repeat workloads separately. --reps and
--headline-reps can be lowered for a smoke, not for final qualification.
The dry-run prints the plan only; actual custom deployments additionally
dry-run the exact checked-out harness before SSH. The existing historical
driver does likewise. The driver stops on failed harness/evidence
collection, preserves partial results and emits a bundle; observed
counter flags from completed custom trials are recorded and yield a
nonzero final status. Do not treat missing or failed trials as passing.
Historical raw archives must also be independently audited for
counter/CPU/regression gates, not just runner exit status.

The distributed generator starts empty and uses one value size per run.
Read-only distributed controls measure misses, not populated hits;
kernel diagnostics prepopulate keys. Mixed inline/heap correctness
is covered by existing tests, not a heterogeneous-value distributed
performance workload in this sweep. The kernel matrix avoids a
131K x 4KiB raw state. No new acceptance threshold: apply original
matched 1.3M V15b.6 throughput/p99/aggregate CPU gates and 2M C
diagnostic targets; report all repetitions, medians/spread and
pressure, not only best result. Independent proof/runtime review
and actual canonical reservations remain outstanding.

### Overnight qualification results (partial matrix; sufficient to advance development)

Raw consolidated archive SHA-256
`4327ae5e778ce66a3bb4b22062d485846b8daa1da0dfe79d3a590e2cf9b8bf14`.
The qualification controller was e8bc8b94dcaf9d5cf6aa374e699da1c3809b9d36;
actual benchmark candidate remains 23e6471dc37209ef215609d268e6774e5b6439cd.
108/249 distributed trials completed: headline 25/25, capacity 44/44,
controls 39/60, historical remainder 0/120. All 180 paired kernel
invocations (360 arm measurements) completed. The next control build
failed on node0 with ENOSPC building libtokio; not an application failure.
No claim of full 2c.6 qualification or sustained throughput.

Headline 1.3M matched D-repeat, five repetitions, medians:

| Revision | Completed/s | p99 ms | Aggregate CPU us/op | Busiest apply ns/op |
|---|---:|---:|---:|---:|
| V15b.6 | 1,299,018 | 4.36 | 12.066 | 155.5 |
| Initial ordered parent | 1,298,331 | 4.87 | 13.084 | 560.3 |
| V16b.1 | 1,299,432 | 4.85 | 13.283 | 554.2 |
| 5d.3 sampling off | 1,299,359 | 4.50 | 12.582 | 243.4 |
| 5d.3 sampling on | 1,299,451 | 4.60 | 12.565 | 243.2 |

Original numerical gates pass: >=1.287M completions, p99 +3.2%
(median ratio; worst paired +7.2%), aggregate CPU +4.3%, both
within 15%; candidate busiest apply ~31.6%. Application CPU is
per client completion, not synchronized replica execution count.

Matched 5d.1 vs 5d.3 C/D, median busiest apply ns/op, three
repetitions except five at 2.05M:

| Setup | Offered | 5d.1 | 5d.3 | Reduction |
|---|---:|---:|---:|---:|
| C | 1.3M | 312.4 | 217.0 | 30.5% |
| C | 1.7M | 314.3 | 206.0 | 34.5% |
| C | 1.85M | 303.0 | 201.5 | 33.5% |
| C | 2.05M | 302.2 | 199.3 | 34.1% |
| D | 1.85M | 295.5 | 205.5 | 30.5% |
| D | 2.05M | 289.4 | 200.2 | 30.8% |

At 2.05M C/D candidate median completions/s 2,047,245 / 2,048,098;
worst delivery 99.69/99.88%, median p99 8.22/6.90 ms,
worst p99 8.78/7.12 ms, median apply 40.8/41.0%, CPU/op ranges
197–232 / 194–218 ns. All candidate capacity trials meet numerical
targets. C peak paired CPU/op baseline/candidate repeats:
301.9/198.6, 305.7/199.3, 302.2/197.3, 301.0/232.4,
303.0/205.5 ns. No tail improvement guarantee at every rate.

Partial distributed controls (medians, two observations per arm
except candidate write-only one): 1K/16K/131K 8B keyspaces
823->618, 1173->920, 1408->1280 ns/op; empty 733->615,
write-only 1033->755. Read misses 145->180 (+24.1%; aggregate CPU
~+1%), 9B 815->885 (+8.6%), 32B 1118->1130 (+1.1%),
256B 1611->1711 (+6.2%), 4096B 2107->2104 (-0.1%).
Retain these regressions; do not infer statistical significance
from two repetitions. Distributed read-only starts empty.

Complete populated kernel: 5d.3 within-layout heap vs inline,
mean of both orders. At 64/1K/16K/131K keys, 8B read-only elapsed
reductions 2.5/4.4/10.4/23.0%; mixed 26.7/18.5/17.9/28.3%;
write-only 34.4/23.4/22.7/32.5%. At 64 keys mixed, heap/inline
ns/op by size: 0B 154/127.8, 1B 176.1/131.2, 4B 174.5/131.2,
7B 175.3/131.9, 8B 176.6/129.4, 9B 178/179.9, 16B 176.2/177.8,
32B 173.3/175.5, 64B 175.7/178.3, 256B 198.4/201,
4096B 291.6/294.9. Above 8 bytes both arms are heap-backed;
not evidence comparing actual alternative inline thresholds.
Elapsed diagnostic, not exclusive CPU or allocation telemetry.

All 108 collected manifests valid, intended commits, matching
binary hashes within deployment, no omitted profiles, no
collection/cleanup errors on completed trials, zero observed
unexpected rejects/unknowns/outbound drops/retained refusals.
Final replica applied/executed counts match (not state equivalence).
Historical V16b.1 policy arm repetition 4 had 390 future-consensus
count drops; do not report all historical counters zero. Candidate
and matched 5d.1 comparisons showed no such drops. Maximum sampled
retained peer charge 624,926,832 B (~596 MiB); no safe history
reclamation or RSS claim. Existing 147 verified items and 112
proof-rejected mutations remain tied to the exact benchmark code.

Owner agreed to advance V16b.3 development without repeating the
remaining 141 trials now. Remaining broader controls, independent
proof/runtime review and final freeze are outstanding; defer the
unfinished workloads to subsequent qualification. 5d.3 is the
preferred experimental performance checkpoint, not a release claim.

### Deployment disk recovery and cleanup

Replica /tmp shares the 63G root filesystem. apt036/apt033/apt031
reported only 22M/4.3M/0 available after the overnight sweep.
Unique deployment directories each retained a roughly 185–199 MiB
Cargo target. The controller never removed these build artifacts.
No change to application code, source lock, trial durations, resource
limits or benchmarked commits in this infrastructure fix.

Stop all benchmark controllers and verify their remote jobs are
finished (exclusive hosts required). From node4 on this branch:

```sh
python3 experiments/deployment_cleanup.py
python3 experiments/deployment_cleanup.py --apply
```

Preview first; apply is explicit and destructive only to rebuildable
`target` directories matching the strict generated deployment name,
owned by the SSH user, with Cargo.toml/runs markers. Refuses root,
symlinks, mounts and visible same-user process references to the
deployment (cwd/exe/argv/open descriptors). It is not a process
isolation or concurrent-deployment lock; do not run alongside another
controller. No sudo, broad /tmp deletion or deletion of source,
raw runs, logs, manifests or archives. Old incomplete build targets
can be reclaimed manually after confirming inactivity; exact old
executable bytes are not retained by this cleanup, hashes remain in
existing evidence. Actual reclaimed bytes reported per host.

New run.py requires 2 GiB available on controller output and each
active host /tmp before deployment; this is an operational margin,
not a performance gate or disk usage bound. After successful complete
execution, cleanup, collection and atomic archive publication, it
checks all expected manifests and removes only the exact generated
deployment's Cargo target. Custom named deployments, failed builds,
failed trials, uncertain cleanup and incomplete evidence are preserved
for manual inspection. Cleanup receipts are sibling *.cleanup.json
files (not modifications to the archived evidence). A cleanup
failure returns an error and retains the evidence; partial removal
of targets across hosts is possible and safe to retry on idle hosts.
The pinned historical and qualification drivers invoke the same
controller-side preflight/cleanup around unmodified pinned runners,
so their measured source commits remain unchanged. No resume
mechanism is required for the owner's decision to defer the remainder;
do not rerun the entire sweep merely to exercise cleanup.

#### Restricted Linux process metadata during cleanup

CloudLab returned EACCES on /proc/2029213/cwd during the initial
preview. Same-UID ownership does not guarantee ptrace/readlink
permission (dumpability and security settings can restrict it).
Preview now records restricted_processes (PID and denied field
names), retaining all readable command, cwd, exe and descriptor
references. Visible deployment references still refuse deletion.
No target was removed by the failed preview.

Review the reported PIDs on the relevant host with
`ps -p PID -o pid,user,stat,comm,args` (replace PID). After
confirming no benchmark/build is running and the hosts are
exclusively idle, manual recovery may use
`python3 experiments/deployment_cleanup.py --apply --allow-restricted-proc`.
Without this explicit acknowledgement, removal refuses restricted
cwd/exe/fd inspection. Unreadable command lines or unknown ownership
still prevent removal even with the flag. All-host preview and
per-target rechecks remain. This is a partial-visibility safeguard,
not proof that hidden references do not exist; no concurrent use,
sudo, or changes to process security settings are required.

Automatic cleanup of an exact generated deployment after the
successful process-stop/collection/archive barrier accepts restricted
link fields with readable command lines, records them in the
cleanup receipt, and still rejects visible references or unknown
ownership/command visibility. It does not authorize cleaning other
deployments. Original performance and proof claims unchanged.

## V16b.3 — shape-based canonical reply reservations and exact R16 sizing

Base: 23e6471dc37209ef215609d268e6774e5b6439cd remains the
preferred measured 5d.3 point checkpoint (~200 ns/op, 2M
completed/s, repeated headline regression passed). This branch
descends from f6bf1bd4253d0bf9aea7b2285813b0048fe86298 (disk
cleanup, overnight results; Rust/formal 50036725014/50036725050
green). Owner reports 55 GB available on each replica host
after cleanup. No new CloudLab performance result. Consensus,
identity and policy descriptor, deterministic application
limits, original abstract model, index trust sites, payload
representation, reference/sources.lock and dependency pins
are unchanged. Canonical serving remains inactive. This is
V16b.3 local admission/encoding groundwork, not a completed
end-to-end resource or delivery theorem.

### Design and exact executable changes

- src/v16_application.rs: introduce ReplyForm, ReplyShape,
  LogicalReplyBound, reply_form, reply_shape, logical_reply_bound,
  reply_encoded_len and supporting verified spec/proof functions
  inside the existing source-audited verus block. Existing
  application transitions and point specialization unchanged.
- src/v16_wire.rs: parse complete canonical command shape metadata
  using the same command_reader/read_commands as validation and
  decoding, without materializing Put value owners. Expose
  encoded_reply_len backed by verified arithmetic; use unchanged
  R16 bytes, field presence, frame length and version. Record
  decoded/parsed descriptor storage sizes for credit calculation.
- src/v16_reply_budget.rs: new canonical try_admit_command takes
  a caller-owned immutable body (separate ingress backing credit
  still required), validates complete structure, computes per-position
  shape charges, checks the sum and reserves one group semaphore
  permit **before** decoding independent values. On refusal, malformed
  input, decoded shape disagreement or over-limit input backing,
  no partially admitted command/position is returned; credit drops.
  Returns AdmittedCommand, splittable into BudgetedCommand and
  ordered unbound positions. The decoded command has its own credit
  pin even if all reply positions are cancelled. Canonical decoder
  and admission metadata stay coupled by exact body and compared
  shape/order; raw parser-to-kernel refinement still open.
- Unbound positions retain the group permit through bind, complete
  and exact encoding; invalid offset returns boxed original owner
  (avoid large Result error). The existing positional identity check
  rejects wrong BatchId/offset; shaped completion additionally
  checks logical image sizes/counts, vector capacities, per-entry
  key/value length and value backing capacity, response projection
  and exact frame bound. ResourceBound is adapter failure with the
  original result and position/credit returned, not an ordered
  Error, retry of application, or authorization to drop a decision.
  Live router must preserve original operation mapping and negotiated
  policy when binding split/coalesced batches; not proved here.
- PositionedReply::encode sizes the actual result, checks against
  reservation, allocates exactly that boxed slice length, calls the
  unchanged bounded R16 writer and requires reported length equal
  to the verified sizing result. Error retains original result and
  position credit. EncodedReply owns the buffer and credit until
  dropped. The generic earlier group reservation/encoder remains
  as a reference; its fixed-buffer contract unchanged. Existing
  count-only legacy positional API remains, not the canonical
  admission route. Its per-position encoding also uses exact sizing.

### Logical reservation formula and proof scope

Let K,V be the negotiated maximum key and value lengths. Full
logical image I = K+V+24 (three 8-byte metadata fields); keys-only
image J = K+24. No admission-time state inspection or hit/miss
discount. Range counts all matching keys even for small limit;
only returned count is capped by positive limit, scan limit,
exact-key maximum one, and floor(response_bytes/24); count_only
has zero entries. Put can generate one change with two images
and at most one previous response, independent of scan limit.
Delete caps changes by scan/delete limits, exact-key maximum
one and floor(change_bytes/24); stages one old image per key,
returns previous images only when requested. Response and
change image counts are capped by their respective logical
byte policies even if keyspace is larger. Multiply capped
counts by I or J and take min with the applicable logical
byte limit. Checked arithmetic conservatively refuses local
admission on overflow, even when a subsequent min could fit.
Error frame 10B; success fixed framed bytes 30 Range, 18 Put,
29 Delete. Per encoded image overhead 5B keys-only (key length,
presence) or 9B full (also value length). Empty present values
retain the value-length field. Frame body must fit u32.

The exact executable sizing proof covers these fixed fields,
metadata, presence, variable byte lengths, additive checked
arithmetic, and rejection of unrepresentable frame lengths.
The verified shape and logical-bound calculation specifies the
actual returned counts and byte formula. The new relational
proof derives the count bounds from the existing application_step
contract, derives logical field maxima initially from the
empty state and preserves them under steps with validated Put
fields; under that inductive invariant proves actual logical
response/change byte totals and R16 size <= the computed
logical bound. No assumption that an arbitrary existing
Application has a canonical field-bounded prestate. This
invariant must be carried through the actual canonical batch
installer and recovered states before activation. No change
to original proof statements, no new trust site or proof bypass.
The proof uses pinned vstd arithmetic lemmas for multiplication.
The existing encoder remains ordinary Rust; checked length
agreement and tests are not a proof of every emitted byte.

Illustration only (not new configured limits): K=64,V=4096,
scan/delete=128,R=512 KiB,C=1 MiB. Uniform old encoded
reservation =525470B. New maximum framed bytes:
count-only Range 30; exact full Range 4223; limit 4 Range
16802; unlimited full Range 525470; keys-only unlimited
11934; Put without/with prev 18/4211; Delete without previous
29; unlimited Delete with prev 525469. Actual missing-key
and count-only success frames are just fixed headers. The
logical change allowance for Put remains up to 8368B even
when no previous response. These are frame bounds, not total
credit savings; broad deletion can be more expensive under
the new fuller accounting. No latency/throughput prediction.
Use cargo test --locked --release --lib position_charge_diagnostic
-- --nocapture to report the actual platform charge breakdown.

### Backing, scratch and ownership tradeoffs (remaining physical gate)

PositionCharge sums logical response/change bytes, fixed
position/result/command/permit records, encoded maximum,
per-image backing K+V plus explicit owner/Arc accounting
units, item array capacity allowances and temporary staging/
growth/handoff/decoded input descriptor allowances. Count
sharing pessimistically per reference; do not rely on hit
rates, deduplication or an admission snapshot. Delete staging
is charged independently of final changes/responses. Separate
physical item allowance for nonempty Vec is 2*max(4,count),
zero for empty (Put previous inline in result); completion
checks final capacities. Additional bounded parser/charge
metadata before permit acquisition is at most MAX_BATCH
positions per admission attempt, not an unlimited vector.
One group permit avoids per-position semaphore contention,
but holds all group credit until the last command/position/
encoded owner drops (a slow position can delay reclamation).
Exact output sizing adds a metadata traversal and avoids
zeroing large worst-case buffers; measure actual tradeoff
on full transport, especially wide ranges. Backing allowance
is deliberately conservative; an actual retained value's
Vec capacity, not only length, is checked. Does not change
global SharedPayload or its weak pool tracking.

Important limitation: the above is explicit charged storage
units plus executable final-result guards, **not yet a proof
of peak physical allocations**. Rust Vec capacity can exceed
requested length; no portable growth-factor or allocator slack
theorem assumed. The capacity guard cannot retroactively
reserve an allocation or turn a post-decision failure into a
deterministic app error. Need bound/enforce materialization
and temporary allocations at creation, including non-origin
scratch and pre-admission/ingress concurrency, and prove
actual canonical field/backing invariant through every
execution/recovery path. Permanent authoritative state and
retained history are separate from reply credits. Channel/
allocator overhead and global RSS are not proved. Need actual
router split/coalesce ownership, immutable operation identity
and exact policy binding, queue/cancel/short-write integration
and no credit waits on the apply owner. These gates must
close before canonical activation, not be hidden by tests.
Full verified Range/Put/Delete behavior and 5d.3 point path
are retained; no new consensus/linearizability/durability claim.

### Verification and tests

Keep all prior 112 mutations and add six proof controls for
missing value length/presence, missing metadata, ignoring
exact-span cap, ignoring count-only flag, lost change bytes
and omitted wire overhead. Preserve source-closure audit,
seven reviewed index diagnostics, SMT/Coq, original Rust,
TCP and etcd/Rust/resource oracle gates. Earlier candidate
e33771d64d361da0a8fdacc01628aa55ee7699f2 passed 163 verified
items and 116 proof-rejected mutations (formal 50039473875).
Expanded theorem initially failed three nonlinear arithmetic
assertions; corrected using pinned vstd multiplication lemmas,
not a weaker contract. Positive expanded proof on
af349e89858d8a325b00c822e3afb9a9be49bb11 passed
(formal 50040542406, mutation stage entered). Its Rust
debug/release, oracle and TCP tests passed, formatting required
correction. Exact final revision CI remains the acceptance
authority; no claim that pending mutation gates have passed.

New tests compare shape charges and exact encoded bytes against
the old writer, exercise state change between admission and
execution, split position identity, group saturation/release,
decoded input credit lifetime, invalid offset, malformed
truncated/trailing commands and atomic refusal, backing-capacity
failure preserving result/credit, canonical policy mismatch,
overflow, and 360 combinations of scan/delete/response/change
limits with empty/maximum small values and Range/Put/Delete
shapes, prev/keys/count flags. Verify exact frame length and
one-byte-short rejection for each result. This is a local
application/encoder test matrix, not distributed canonical
serving or fault-injection evidence. Full canonical transport
and new allocations are not benchmarked by the point workload.

### Carry deferred V16b.2c.6 regression workloads forward

experiments/v16_2c6.py accepts --candidate and --baseline,
resolves each to an exact commit once, records both in plan.json,
and uses the candidate in historical D-repeat, capacity/controls
and kernel. Default pinned checkpoints and previous matrix
remain available. New planning test confirms all ten deferred
distributed control shapes carry forward with matched seeds
and rotated order for later candidates. The remaining eight
historical workloads retain the original five-arm D-repeat.
The previous 108 completed trials/360 kernel measurements
are preserved in the overnight archive, with 21 controls and
120 historical trials deferred. Because a subsequent revision
is a different candidate, re-run all 60 matched controls +
120 historical trials (180 trials, not 141 mixed-revision
trials). Use original short duration, limits and cleanup;
do not increase history/retention exposure. Run after exact
CI green and when useful for subsequent V16b qualification:

```sh
CANDIDATE=$(git rev-parse HEAD)
python3 experiments/v16_2c6.py --candidate "$CANDIDATE" \
  --baseline 23e6471dc37209ef215609d268e6774e5b6439cd \
  --stage controls --stage history --dry-run
python3 -u experiments/v16_2c6.py --candidate "$CANDIDATE" \
  --baseline 23e6471dc37209ef215609d268e6774e5b6439cd \
  --stage controls --stage history
```

Current driver exercises point backend regression only, not
actual canonical reservations/encoding, since V16b.4 activation
is absent. Add canonical point/range/mixed workloads and
reservation occupancy/refusal/encoded bytes, scan/return,
partial writes, cancellation, catch-up/replay/identity/policy
fault and distributed oracle tests during V16b.4–6. Retain
original V15b.6 matched 1.3M gates and 2M diagnostics; no
new approved threshold. Independent correctness review and
the physical resource gate above remain before freeze.

## V16b.3b.1 — reply ownership and destruction order (candidate)

Source base: adb03ee3a867b0d415847f8612da8430f434ea31
(reviewed V16b.3). Implementation commit:
332ef31aac211045b247d84b677b11e623545ced. Development branch:
dev/v16b-physical-resources. The owner approved fail-stop for
unexpected unrecoverable post-order physical/invariant failures,
rather than a replicated application error, skipping or re-executing
a possibly applied operation. This increment does not yet install
that policy in the network application owner; canonical serving is
still inactive.

### Ownership correction and audit

Rust destroys struct fields in declaration order. Previously
PositionedReply and PositionMismatch declared their reservation before
the result; on last-owner cancellation the semaphore could return
credit before response/change vectors and their retained payloads
finished destruction. Declare the result before the position in both.
PositionMismatch now exposes only borrowed result/position access
(the reason remains public); external code cannot consume these two
owners independently. The internal test can still exercise a
completion retry without re-executing the application. Real
post-order identity/resource-invariant faults must not use this as a
recovery protocol.

AdmittedCommand now drops its entire position Vec before its
BudgetedCommand, which pins the group while the array is destroyed.
BudgetedCommand already drops the decoded command before credit.
UnboundReplyPosition owns credit and only scalar/Copy descriptors;
ReservedReplyPosition contains the unbound owner. PositionedEncodeFailure
and EncodeFailure retain the entire reply wrapper. BudgetedReply and
EncodedReply already declare their result/buffer before credit.
Successful encoding explicitly drops the logical result before
moving the existing permit pin into EncodedReply. Encoding failure
drops the temporary buffer and returns the original wrapper.
No new semaphore acquisition, clone, allocation, copy or per-op
synchronization on the production path. No wire format or application,
consensus, deterministic policy, dependency or proof changes.

Scope: intact wrappers, cancellation of queued local results,
encoding success/failure, position/shape mismatch, and encoded owner
destruction. The split into_parts API and legacy position Vec still
require a group pin while destroying descriptor-array storage or a
separate storage charge; element credits alone cannot cover the
array's final deallocation. Document that caller obligation rather
than claim full lifetime enforcement. Future live router/writer must
close it with coupled consuming ownership, and separately account for
queue storage, partial/zero-progress writes, cancellation, and
transfers to current state and history. Backing shared with another
domain is not necessarily freed when a reply drops. No claim of a
physical allocation bound, actual writer fault coverage, or global
runtime refinement.

### Targeted tests and verification

Add two tests in src/v16_reply_budget.rs. The positioned lifetime
test creates a real application result with a heap-backed value,
drops all other strong owners, and checks a Weak<Payload> at the
last ReplyCredit destructor immediately before the semaphore permit
is returned. It covers a closed oneshot receiver, identity mismatch,
resource-bound mismatch, encoding-bound failure, and successful
encoding followed by simulated partial consumption/cancellation.
The admitted-command test checks independent decoded-value
destruction. The thread-local observation hook is test-only and
does not alter struct size or production execution. It checks
payload destruction, not allocator/Arc-header deallocation or
Vec allocator slack; it is not a formal lifetime theorem or
distributed writer test. Restoring the original field order should
fail the positioned lifetime test. Existing proof mutations are
unchanged (118 required); no new theorem/contract is introduced.

Exact implementation CI:
https://github.com/ltseng3/rabia-rs/actions/runs/50051209282
(Rust) and
https://github.com/ltseng3/rabia-rs/actions/runs/50051209290
(formal). These runs were not yet complete when this entry was
written; consult the exact final revision's workflows for acceptance.
The historical 167 verified items and 118 proof controls are not
new candidate measurements. Preserve the reviewed seven index
diagnostics, pinned Rust 1.99.1 / Verus 0.2026.10.18.7d82994,
source closure and original proofs.

### Performance and quick CloudLab diagnostics

No new measured performance claim. The field-order fix should
have negligible cost; explicit logical-result destruction may shift
when a shared backing's last reference is released, without adding
an extra free or permit acquisition. Field layout may change
compiler padding, so measure actual PositionCharge on the host;
the test hook does not change the layout. The point-serving adapter
does not exercise this canonical reservation path. Do not run a
large distributed matrix merely to measure this change. Use the
pinned toolchain in a detached worktree on an exclusive host:

```sh
git fetch origin dev/v16b-physical-resources
CANDIDATE=$(git rev-parse origin/dev/v16b-physical-resources)
git worktree add --detach "../rabia-v16b3b-${CANDIDATE:0:12}" "$CANDIDATE"
cd "../rabia-v16b3b-${CANDIDATE:0:12}"
set -o pipefail
OUT="$HOME/v16b3b-smoke-${CANDIDATE:0:12}-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT"
{ git rev-parse HEAD; rustc --version; cargo --version; uname -a; lscpu; df -h .; } 2>&1 | tee "$OUT/environment.txt"
cargo test --locked --release --lib v16_reply_budget::tests:: -- --nocapture 2>&1 | tee "$OUT/reply-budget.txt"
cargo test --locked --release --lib position_charge_diagnostic -- --nocapture 2>&1 | tee "$OUT/charges.txt"
tar -czf "$OUT.tar.gz" -C "$(dirname "$OUT")" "$(basename "$OUT")"
sha256sum "$OUT.tar.gz"
```

Next: enforce chargeable allocations at construction (not
post-allocation capacity checks), close independent per-replica
execution workspace and ordered field-invariant composition, then
integrate live canonical serving. Keep the one-per-group permit
initially. Measure full position/group reservation, actual backing
and scratch high-water and group lifetime before optimizing credits.
Retain 23e6471d as the measured point-serving reference. No new
approved performance thresholds or consensus/recovery changes.

### V16b.3b.1 — exact CI and CloudLab smoke evidence (2026-12-17)

Tested source: 5e5bae4c0c7c43e944aeb5205430c7ae9701960d.
The first implementation commit's debug/release tests and Clippy
passed; rustfmt rejected two test formatting lines. The exact
formatter diff was applied in 5e5bae4. Both final workflows passed:
Rust 50051671106, formal 50051671141. Inspected raw final Verus
job 154299395997: 167 verified, 0 errors; source closure passed;
118 distinct REJECTED (proof error) mutation lines, no unexpected
acceptance. Evidence artifact 17114204609:
https://github.com/ltseng3/rabia-rs/actions/runs/50051671141/artifacts/17114204609
SHA256 0cd8f54ffe1a7257d7b3403b0c3038a9f46be9cec50a6809f5299ebab1937bd2.
Rust job 154299396111, etcd oracle job 154299395440, Coq job
154299396471 and SMT job 154299396499 succeeded. The lifetime
tests are executable evidence, not a new formal ownership theorem;
the proposed reversed-field-order runtime negative control has
not been run independently.

Owner supplied CloudLab archive
v16b3b-smoke-5e5bae4c0c7c-20261217T124513Z.tar.gz,
SHA256 6300b7bbb11984aeb6b8c30a079f19569e73d5d08ac5c0df48db85d5d57aefff.
Node4: Xeon E5-2650 v2, 16 physical cores/32 threads, 62 GiB RAM,
52 GB free disk; Rust/Cargo 1.99.1. Detached exact revision,
clean status. The shell lacked rustup on PATH; use the existing
"$HOME/.cargo/bin/cargo" +1.99.1 rather than installing a distro
toolchain. Commands:
```sh
"$HOME/.cargo/bin/cargo" +1.99.1 test --locked --release --lib v16_reply_budget::tests:: -- --nocapture
"$HOME/.cargo/bin/cargo" +1.99.1 test --locked --release --lib position_charge_diagnostic -- --nocapture
```
14/14 tests passed (0.04s harness elapsed; not per-operation
timing), diagnostic 1/1 passed; both command statuses 0.
Illustrative policy K=64,V=4096, scan/delete=128,
R=512 KiB,C=1 MiB. Raw calculated charge units (bytes):

| Shape | Response | Change | Backing | Scratch | Frame | Total |
|---|---:|---:|---:|---:|---:|---:|
| count-only | 0 | 0 | 0 | 4592 | 30 | 5414 |
| exact | 4184 | 0 | 4216 | 4976 | 4223 | 18775 |
| range-limit-4 | 16736 | 0 | 16864 | 4976 | 16802 | 56554 |
| range-all | 524288 | 0 | 539648 | 16880 | 525470 | 1619366 |
| keys-only | 11264 | 0 | 539648 | 16880 | 11934 | 592806 |
| put-no-prev | 0 | 8368 | 8432 | 5488 | 18 | 23994 |
| put-prev | 4184 | 8368 | 12648 | 5488 | 4211 | 36587 |
| delete-exact | 0 | 4184 | 4216 | 39600 | 29 | 49717 |
| delete-all-prev | 524288 | 535552 | 1079296 | 1137136 | 525469 | 3843493 |

Other charged units account for the difference between the displayed
components and total. These are computed reservations, not observed
allocator consumption, live occupancy, peak RSS or throughput.
At 384 simultaneous homogeneous 64-op groups, exact Range demands
440.039 MiB, Put without prev 562.359 MiB, Put with prev 857.508 MiB,
keys-only 13893.891 MiB, broad Delete with prev 90081.867 MiB.
50/50 exact Range/Put without prev demands 501.199 MiB.
At an illustrative 512 MiB budget, only 446 exact, 349 Put without
prev, 229 Put with prev, 14 keys-only, 5 broad Range or 2 broad
Delete with prev homogeneous groups fit. These are projections,
not a runtime budget default or an observed admission bottleneck.
A 64-op group may also be subject to separate command byte limits.

Next design: prioritize enforcing construction and separating
replica-local reusable execution scratch from origin reply credits.
Keys-only backing is 91.0% of total because full-value backing is
charged per response image despite keys-only projection. Verify
actual backing ownership before reducing this term. Exact Delete
scratch is 79.7% of total; investigate single-entry staging and
avoid unnecessary generic capacity allowances. Count-only Range
still charges maximum input value allowance; distinguish actual
decoded inputs from scratch, with immutable canonical validation.
Do not reduce any charge until its backing/temporary invariant is
enforced. Keep one permit per group and preserve policy/error
semantics. Next diagnostic should compare actual bounded construction
and per-replica scratch high-water against reservations under matched
point, projected Range and broad Delete workloads. No new distributed
benchmark or performance acceptance threshold at this checkpoint.

V16b.3b.1 ownership correction has passing exact-source CI and
CloudLab local smoke; independent review and full physical-resource
milestone remain open. Documentation-only evidence commit does
not change the tested executable. Split descriptor storage,
creation-time capacity, independent non-origin execution, field
invariant composition and long-term backing transfer remain open.

## V16b.3b.2a — bounded canonical adapter construction (candidate)

Parent: 7e7e36254ff16721aaa94461e73e057c29f8aa3f (V16b.3b.1
qualified executable 5e5bae4 plus CloudLab evidence). Initial implementation:
637e7aa2d9ccec62ea219f76adb1c3599a47d344; follow-up in this
documentation's commit tightens the byte-fill guarantee, adds injected
failure and maximum-count controls, and applies the actual rustfmt diff.
Branch dev/v16b-physical-resources. This is an independently reviewable
adapter increment, **not completion of V16b.3b**.

### Implementation and resource boundary

- src/v16_wire.rs: add ordinary Rust exact_vec<T>. From an empty Vec,
  try_reserve_exact(count), map refusal to WireError::Allocation, and
  reject a non-ZST reported capacity different from count before
  materializing elements. A successful constructor requests count
  elements without speculative geometric growth and accepts only that
  reported capacity. Do not claim hidden allocator overhead or
  transient allocator slack during a rejected request is bounded.
  Canonical decode uses it for parsed descriptors, retained descriptors
  and independent Put bytes. The parser visits no more than the
  validated count; complete validation still precedes materializing
  independent values. Retain exactly input.len() bytes via push within
  established spare capacity; do not rely on arbitrary bulk insertion
  (Rust Vec guarantees no reallocation for push with spare capacity).
  The encoded output similarly initializes through bounded push and
  converts to Box<[u8]> only at equal length/capacity. See the Rust Vec
  Guarantees section: https://doc.rust-lang.org/std/vec/struct.Vec.html#guarantees.
  CommandBatch::encode's existing input-body builder, SharedPayload
  Arc allocations, ingress and runtime queues remain outside this
  new enforcement. No unsafe code.
- command_reply_forms now stores at most MAX_BATCH=128 shapes on
  the stack and returns the populated prefix length. Admission
  computes checked PositionCharge records in a fixed Option array;
  no heap shape/charge descriptors before the semaphore acquisition.
  The separate command_position_charges diagnostic API may still
  allocate its exact-sized result vector; it is not the admission path.
  Fixed arrays bound per-attempt stack units, not concurrent task
  stacks or total ingress memory. Keep old conservative scratch
  terms until execution/backing lifetime invariants close.
- src/v16_reply_budget.rs: ReservedPositions privately owns the
  Vec IntoIter and then its independent ReplyCredit in destruction
  order. Iterator, DoubleEndedIterator, ExactSizeIterator, FusedIterator
  and pop allow consuming positions without exporting raw storage.
  An exhausted iterator still owns its allocation/credit until drop.
  Both legacy try_reserve_positions and AdmittedCommand::into_parts
  now return the owner, not a Vec. Router must destroy drained owners
  promptly; a new external container still needs its own accounting.
  Charge size_of::<ReservedPositions>() conservatively per position
  (including legacy position_bytes); preserve one semaphore acquisition
  per group. One extra shared pin per group, not per operation.
- ReserveError::Allocation and EncodeError::Allocation distinguish
  local construction failure from structural invalidity and deterministic
  application errors. Pre-order allocation refusal cancels the entire
  admission; no partially decoded command escapes. Encoding allocation
  failure retains the already-produced result/credit. No new recovery
  or replay semantics. OOM at infallible Arc/Box allocations can still
  abort the process; actual post-decision runtime fail-stop integration
  remains a later gate. No claim that all allocation failures are
  recoverable or that allocator failure is a replicated outcome.
- No consensus/application semantics, wire bytes, peer policy, dependency
  pins, proof entry points, source-closure exclusions or trusted sites
  changed. Pinned vstd std_specs/vec.rs at
  7d829946231d6413a398f6e4160cdfe951261dad models with_capacity,
  try_reserve_exact and push in terms of sequence contents, not actual
  capacity. No new trusted capacity spec or formal capacity theorem
  is introduced. This is executable adapter enforcement using Rust's
  documented allocation API. Application Range/Delete staging, result
  vector allocation, bounded replica workspace, canonical installer
  field invariant, cross-domain backing and actual router/writer
  composition remain open.

### Verification and tradeoffs

Initial implementation 637e7aa2 passed 123 library tests in both profiles,
89 Python harness tests, strict Clippy, TCP and pinned etcd oracle.
Rustfmt rejected one line wrapping; fixed per log. Initial workflow
50057818891 (Rust), 50057818871 (formal). Final exact-source CI must
be checked before acceptance; no pending gate reported as passed.
The follow-up adds two tests (four new tests overall):
drained_position_storage_keeps_credit_until_destroyed;
exact_allocation_refusal_never_calls_encoder (including usize::MAX
capacity overflow); canonical_allocation_failures_preserve_credit_and_result
(thread-local one-shot injection at position array, both decoded
descriptor allocations, Put bytes and encoded output; no production
hook); full_batch_admission_preserves_every_position (128 operations).
Existing 118 formal mutations retained; no new theorem/contract to
mutate in this adapter-only increment. The allocation tests are not
formal heap proofs or real allocator OOM experiments.

No measured throughput gain. Two pre-admission heap vectors replaced
by bounded stack arrays, potentially cheaper at high request rates or
Busy refusal; larger stack frames and zero-initialization may cost
more at group size 1. Exact descriptor/value construction avoids
speculative growth and iterator collection specialization; per-byte
push may cost more than optimized memcpy/memset if not optimized by
the compiler. Measure large values and broad response encoding before
choosing a faster audited construction. The added group pin retains
credit until iterator drop and adds small owner size/Arc traffic
(one additional lifetime pin per group). The charge is conservatively
increased, not reduced; keys-only, count-only and exact-delete savings
remain evidence-driven next steps. No physical backing guarantee
for previously existing arbitrary application state, no global RSS
claim. No change to historical point-serving performance acceptance.

### Quick local/CloudLab checks

Use exact revision in a detached worktree on the existing exclusive
host, with the pinned toolchain (node4 PATH may omit Cargo):
```sh
"$HOME/.cargo/bin/cargo" +1.99.1 test --locked --release --lib v16_reply_budget::tests:: -- --nocapture
"$HOME/.cargo/bin/cargo" +1.99.1 test --locked --release --lib position_charge_diagnostic -- --nocapture
"$HOME/.cargo/bin/cargo" +1.99.1 test --locked --release --lib v16_wire::tests:: -- --nocapture
```
The diagnostic adds actual type sizes for position owner and fixed
charge/form arrays. Compare totals and layout against 5e5bae4;
these are capacity/stack units, not actual peak memory or latency.
Do not infer distributed throughput from the point adapter, which
does not serve canonical responses. Next design must bound verified
execution construction and per-replica workspace without expanding
the trust boundary or changing ordered error priority.

### V16b.3b.2a — exact CI and CloudLab qualification (2026-12-17)

Tested executable bbe6595f99ae6b6f346b21d76731400670a81f03.
Exact Rust workflow 50058593924 and formal workflow 50058593835
both completed successfully. Rust job 154323215482: 125 library
tests passed, zero failed, one ignored in each of debug/release;
all four new adapter tests passed in both profiles; 89 Python harness
tests, TCP smoke, rustfmt and Clippy passed. etcd oracle job
154323214968, SMT job 154323215028 and Coq job 154323215587 passed.
Raw Verus log (job 154323215618) confirms 167 verified, 0 errors,
source closure and reviewed exclusions, and 118 distinct
REJECTED (proof error) mutation lines. No unexpected acceptance
observed. Verus evidence artifact 17119586939:
https://github.com/ltseng3/rabia-rs/actions/runs/50058593835/artifacts/17119586939
SHA256 2c144ea1165f3b7eef38adb8de5c91bbd50178972734e0104a422d1743647ad2.
Toolchain pins unchanged; no new theorem or trusted site.

Owner-provided CloudLab archive:
v16b3b2a-smoke-bbe6595f99ae-20261217T143700Z.tar.gz
SHA256 df59d5db770a7a1b453be4efd52c44a1654b53c4f71b4a931b7b8a0771ea938e.
Inspected environment, status and raw test outputs directly.
Node4, Xeon E5-2650 v2 (16 physical cores, 32 threads, two NUMA
nodes), Linux 6.8.0-149-generic, 62 GiB RAM, 52 GB available disk,
rustc 1.99.1 (58cf8f9c3), cargo 1.99.1 (5f94df478), exact clean
detached revision. All three commands above returned status 0:
18/18 reply-budget tests (including diagnostic), 4/4 wire tests,
separate charge diagnostic 1/1, nine shapes reported identically
in both invocations. Harness elapsed 0.03 s for the 18 tests is
not a per-operation latency or benchmark result.

Measured type layout: MAX_BATCH=128, ReservedPositions=40 B,
[Option<PositionCharge>; MAX_BATCH]=16384 B,
[ReplyForm; MAX_BATCH]=2048 B. Combined array type sizes 18432 B
(18 KiB), not measured actual stack frame or stack high-water.
At 250/384 simultaneous attempts these array sizes alone would
represent 4.395/6.750 MiB respectively if all arrays were live
independently; these are hypothetical concurrency projections,
not Tokio task memory measurements. Keep bounded ingress concurrency
and inspect compiler stack usage before increasing batch size.

| Shape | 5e5bae4 total B | bbe6595 total B |
|---|---:|---:|
| count-only | 5414 | 5454 |
| exact | 18775 | 18815 |
| range-limit-4 | 56554 | 56594 |
| range-all | 1619366 | 1619406 |
| keys-only | 592806 | 592846 |
| put-no-prev | 23994 | 24034 |
| put-prev | 36587 | 36627 |
| delete-exact | 49717 | 49757 |
| delete-all-prev | 3843493 | 3843533 |

All five displayed components (response, changes, backing, scratch,
frame) unchanged; precisely +40 B/position for the conservative
owner charge, +2560 B per 64-op group, +0.610/+0.938 MiB for
250/384 groups. The owner itself exists once per group. Do not
optimize this small conservative overcharge before the larger
execution/ownership obligations. Existing count-only input,
keys-only backing and exact-delete scratch opportunities remain.

No matched latency, allocator-count, RSS, or distributed throughput
measurements in this archive. Byte-fill loop performance and actual
stack usage remain open. No additional CloudLab run needed for this
adapter smoke checkpoint. Next increment should focus on bounded
verified application materialization, with independent reusable
replica scratch as the subsequent integration goal. Preserve Range
and Delete error priority, no partial mutation on deterministic
failure, full logical outcomes and original proof contracts.
Do not add an unreviewed capacity assumption to pinned Verus.
V16b.3b.2a passes exact-source CI and local smoke; independent
review, application construction, workspace, canonical installer,
cross-domain ownership and live fail-stop integration still open.
This evidence-only README commit does not change executable source.

## V16b.3b.2b — explicit bounded application entry growth (candidate)

Parent 4a08af5129e6e17ec3c63d02f0a18dac6b959a3a. The
V16b.3b.2a qualified executable is bbe6595f99ae6b6f346b21d76731400670a81f03.
This increment modifies the actual verified full application Range
response and DeleteRange staging vectors, not the point benchmark
adapter. Introduce bounded_entry_push inside the existing audited
verus! block. Track requested capacity independently of Vec internals:
start at zero, grow only when the requested capacity is exhausted,
double with checked-by-construction clipping to maximum (first
element requests one). Allocate a new Vec with requested target and
move the existing entries in order using push within requested
capacity, then append the new entry. No backing clone or speculative
unbounded geometric growth; at growth old and new arrays coexist.
Requested capacity never exceeds the computed shape/byte count cap.
Range uses shape.responses clipped by response_bytes/24; DeleteRange
staging uses shape.scratch_entries clipped by change_bytes/24.
Count-only, empty and failed-before-materialization operations allocate
no result/staging array. Exact spans request at most one. Existing
error priority and mutation order are unchanged: each logical
charge and count check precedes materialization; delete preflight
still finishes before any authoritative deletion.

The helper's internal contract proves sequence preservation and
requested-capacity bounds, not allocator physical capacity.
The loop invariants tie the cap to the same executable reply_shape
and accumulated logical bytes, with minimum 24B per entry.
Retain all existing public theorem statements and trust sites.
Two additional proof mutations target failure to grow at the clipped
boundary and dropping an entry during relocation; acceptance requires
proof rejection (not parser or type failure). No new trusted spec,
unsafe code, proof exclusion or application error.

Tradeoff: explicit bounded growth requests may cause more allocations
for small broad responses (1,2,4,... rather than Vec's typical first
allocation of four). Moving descriptors can cost more than allocator
in-place realloc, but avoids relying on its growth policy. Exact reads
and deletes avoid generic spare request. Existing conservative
PositionCharge remains unchanged; at a growth step two requested
arrays can coexist (bounded by twice maximum). Vec::with_capacity
may report more capacity than requested; pinned Verus models only
contents, and actual capacity checks/allocator metadata and OOM
fail-stop integration are not yet established for this verified path.
Infallible allocations may abort. Do not interpret this as a physical
heap theorem. No measured latency or throughput claim. Remaining
V16b.3b gates: actual capacity enforcement boundary, independent
non-origin workspace, canonical installer field invariant, backing
transfers and integrated qualification. Preserve the full application
outcomes for future transactions/MVCC; no consensus or wire change.
CI must verify the exact revision, existing 118 and two new mutations,
source closure and Rust/etcd gates. This candidate is not qualified.

### V16b.3b.3a — single-result non-origin installation (candidate)

First V16b.3b.2b executable candidate 6ab3297626a5d20c0c01c03df08cdfe4ebec300a:
Rust debug tests and the reviewed-index application proof passed at
initial inspection (Rust 50079245910, formal 50079245854); full
qualification pending. This follow-up adds a separate non-origin
installation route and two runtime tests; it is not active serving.

OrderedApplication::install_discard_slot uses the same verified
ApplicationOrder cursor/replay admission as install_slot. It returns
Discarded::{Empty,Replay,Applied(BatchId)} rather than a full results
vector. Application::execute_discarded_batch calls the very same
execute operation dispatcher once at each original offset. The full
trace and outcomes are ghost sequences only; each actual result is
destroyed at the end of its loop iteration, including deterministic
errors. The internal proof relates the exact same batch_steps trace,
cursor and replay-key behavior to its result, without a reply-budget
precondition or a new trusted assumption. The original full installer
and its public contract are unchanged; this separate route is intended
for batches with no local recipients, not mixed origin routing and
not future watch/history suppression. It has no batch-length vector
of Applied results. It does not yet reuse transient Range/Delete
staging arrays, remove decoded input storage, or enforce an independent
fixed execution workspace/physical backing bound. No runtime activation,
new protocol, recovery rule, or claim that replay decisions are genuine.

Add bounded_entry_growth_tracks_requested_capacity (11 caps, including
nonpowers of two and 128; order/content and observed Vec capacity on the
test allocator) and discarded_install_matches_full_state_and_replay
(mixed Put/Range/Delete, deterministic DeleteLimit, empty/replay,
out-of-order and wrong-kind/size refusals; later full read, revision
and cursor compared). Add two negative proof mutations for wrong
non-origin operation offset and loss of replay outcome. Acceptance
requires all 122 mutations including the original 118 to be rejected
as proof errors. Existing application and source-closure gates intact.

Tradeoff: avoids accumulating up to MAX_BATCH full result owners
on a non-origin replica, without additional synchronization or
per-operation admission waits; full output still materialized and
destroyed per operation. It can improve peak live ownership and cache
locality but may not improve CPU time; later compact/reusable execution
must preserve the full logical outcome witness and any future MVCC
history/watch event requirement. Next: actual reported capacity
enforcement, workspace reuse, canonical policy/field invariant at the
real installer, and ownership transfer into authoritative state/history.
No measured performance claim or new benchmark threshold.

#### Non-origin proof visibility correction

Candidate 8ffd32fa91748db2af780771821b2a090ba35fc7 passed debug
Rust tests and the etcd oracle; Verus rejected the public contract
before SMT checking: `disallowed: field expression for an opaque
datatype` at final(self).application.policy(), because OrderedApplication
has private fields. Source closure passed. Full mutation suite was
skipped on this failed positive proof (not a mutation rejection).
Preserved failed log: formal run 50079849487, job 154397311254,
artifact 17127858671, trust.jsonl. Factor the identical logical
relation into closed spec discard_installation, following the existing
point_installation pattern; no condition removed, no trust added.
The Rust-only implementation is unchanged. Re-run the positive
proof and all 122 mutations on the corrected revision.

The closed-spec correction 326508c4 passed source closure and
eliminated the opacity error, but the positive gate reported a
resource-limit exhaustion in Range's scan loop, not a counterexample.
Formal run 50080333742/job 154399032636/artifact 17127209104
preserves the precise diagnostic. The original 6ab32976 proof
had passed this loop. Separate scalar next-image capacity arithmetic
into range_growth_room, keeping the same premises and cap relation
and avoiding inline shape arithmetic in the large sequence/index
context. No proof-resource threshold or trust audit changes.
The prior 8ffd32fa Rust log confirmed 127 debug and release library
tests including both new tests, TCP, Clippy and etcd passed; rustfmt
rejected a test line break (corrected here per exact diff).

### V16b.3b.4a — compose logical field invariant at both batch installers

The corrected single-result candidate ec994d7a10577ba0275f36f9de5a3d7a2c75f4d9
passed the positive reviewed-index application proof at initial
inspection (formal 50080839106); full suite pending. This follow-up
adds an inductive proof over each actual batch trace. The private
input_fields_bounded predicate quantifies over Put fields; the
recursive trace_fields_at lemma invokes the existing verified
step_fields_bounded at each offset from the field-bounded initial
state. batch_preserves_fields discharges the conditional preservation
relation for any pair of key/value maxima. The existing full and
discarding execution loops invoke it on their actual full outcome
witnesses; their installer contracts include preservation, including
unchanged-state empty, replay and error cases. No existing contract
weakened. New proof mutant omits the induction step; require 123/123
proof-rejected mutations on the exact source. These are logical length
bounds, not capacity or backing invariants. The actual canonical
runtime still needs a policy-pinned owner, validated inputs, proof of
caller premises and a recovery/snapshot invariant; not active serving.

### V16b.3b.5a — remove only structurally absent value backing charges

CloudLab 5e5bae4/bbe6595 evidence motivated this adapter accounting
change. For keys-only Range response images, charge key maximum
plus all prior owner overhead, not a nonexistent value's maximum.
The actual verified Stored::entry branches to None without calling
StoredValue::share when keys_only; the verified range success
relation and executable completion guard require that projection.
Change images and Delete staging remain fully charged. Separately
remove the decoded-input value-byte term only for non-Put forms:
the actual canonical decoder constructs independent value owners
only in Fields::Put, while read/delete span bounds borrow the
immutable ingress body (separately credited by its caller). Retain
all other scratch, descriptor, logical, frame and key charges.
No hit-rate, deduplication, existing-state value-capacity or allocator
slack discount. This is an absence-of-owner reduction, not a general
physical allocation theorem or transfer of backing to history.

Two runtime tests compare negotiated value maxima for projected,
count-only, full Range and Put forms, and ensure a full-value result
cannot pass keys-only completion; failure retains result and credit.
Keep existing shape/limit matrix and negative controls. Predicted
for the previous illustrative K=64,V=4096 policy at bbe6595 layout:
count-only -4096 B/op; exact full Range -4096 B/op; broad keys-only
-528384 B/op (128*4096 response backing plus 4096 decoded input);
Put unchanged. Actual platform diagnostic required, not measured
performance. Conservative exact Delete and broad staging allowances
remain until workspace and backing lifetimes are enforced.

Tradeoffs: simple shape-dependent arithmetic at admission; no added
semaphore acquisition, synchronization, wire/policy changes or
consensus semantics. Potentially much higher modeled keys-only
admission utilization, but no measured throughput/latency or actual
RSS reduction. Cross-domain ownership transfer into current state,
future MVCC history/watch and retained command bodies remains open.
Actual fixed/reusable workspace and creation-time reported capacity
checks within verified application remain open. Do not activate
canonical serving or mark the complete physical gate passed.

Candidate 637c6dc7 passed both Rust test profiles and the etcd
oracle at initial inspection, but the positive formal gate rejected
the recursive field induction's application_step precondition.
Run 50081542472, job 154403353626, artifact 17128859098.
The trace relation quantifies over adjacent states at j and j+1;
instantiate that exact trigger at j=index-1 before invoking
step_fields_bounded and assert the matching bounded Put premise.
No changed theorem premise or trust, and keep the induction mutant
anchored to the actual call. Candidate still requires exact-source
qualification and full mutation evidence.

### V16b.3b.4b — policy-pinned canonical non-origin owner and fail-stop boundary

The corrected logical induction candidate 5f9415ff5c0322e2ab5c6c629bc0c5fe691da1c7
passed the positive reviewed-index proof and entire Rust workflow
50082021927 at initial inspection; formal mutations still running.
The preceding ec994d7 non-origin checkpoint passed 173 verified,
zero errors, source closure, all 122 proof mutations, and both CI
workflows. Artifact 17128542812 (SHA256
15ff4402697391fce17f601c2406ef546ff00328cbf68b902d143ff8cb4f892f).
The standalone bounded-growth 6ab3297 checkpoint passed 169 verified,
zero errors and all 120 proof mutations (artifact 17128004602,
SHA256 0aaaa5e9bffeec32d768836019faf3724fd5cdb59cee1cef41f13b67d9cc020d).

This follow-up moves the logical field induction to an actual local
canonical non-origin boundary, without network activation. Inside
the existing audited verus! block, CanonicalOrder encapsulates
OrderedApplication and immutable key/value/count maxima. Its new
constructor proves the field invariant from the empty state; its
only mutating entry install_discard rechecks actual Put operand
lengths with verified put_batch_fields_fit, invokes the existing
discard installer and proves the invariant again. Its verified
prestate premise is supplied by construction/previous mutation of
this private owner; no arbitrary prestate/recovery constructor.
One new proof mutation skips the value-size check (124 total).
Existing full installer proof unchanged, but full origin adapter
and actual router composition still open.

src/v16_policy.rs adds CanonicalNonOrigin, an ordinary Rust adapter
with exact immutable canonical Policy. It compares the provided
peer descriptor byte-for-byte, checks slot/body kind, decodes the
same immutable command body with checked allocation and pinned
CommandLimits, collects actual borrowed operations in a bounded
MAX_BATCH stack array, and calls CanonicalOrder. No origin reply
credit, no heap operation descriptor array, no credit wait. Caller
must still establish genuine decision provenance, exact BatchId/body
binding, authentic negotiated descriptor, independent ingress credit
and no local recipients; no end-to-end theorem. Empty/replay/new
outcomes preserved. Existing deterministic application errors are
executed and discarded as normal, not fatal.

After order, unexpected local boundary error logs slot and reason
and exits the replica process with status 70, without unwinding
or reapplying an operation. This is fail-stop as approved, not
a new replicated error/recovery policy. Infallible allocator OOM
may abort independently. CanonicalNonOrigin is not wired into
network serving. Test checks actual Put bounds without slot
consumption, policy mismatch, malformed/kind/out-of-order refusal,
empty/new/replay and deterministic DeleteLimit. Child-process
test observes real fatal process exit on policy mismatch (no
core dump or panic catch). Exact CI and 124 proof controls required.

Cost: duplicate logical Put length check is intentional to close
the verifier caller premise independently of parser refinement;
bounded stack normalization costs up to MAX_BATCH*sizeof(Operation)
per active owner call; raw decoder and per-op materialization still
allocate independently. No throughput prediction. This closes the
local logical empty-state/checked-step composition for this
non-origin route, not parser refinement, recovery, actual physical
workspace reuse, cross-domain backing or origin delivery. These
remain pre-activation gates.

#### V16b.3b.4b follow-up: verification and lint correction

The policy-boundary candidate `85e33d0` passed 132 Rust tests in both debug and release, including the child-process fail-stop test, TCP tests, and the etcd oracle. Its formatting and Clippy gates failed (formatting in the new adapter and a collapsible nested input-check conditional). The Verus source-closure gate passed, but the positive Range loop verification exhausted its solver resource limit; this is a failed proof run, not evidence of a counterexample or a successful proof. The follow-up replaces the nested conditional with an equivalent match, retains the oversize-input mutation, applies the formatter corrections, and isolates the sequence-projection/entry-charge extension in a proved helper. No change to proof limits, trusted sites, application semantics or capacity policy. The follow-up is a candidate until all exact-revision CI gates pass. The earlier fully qualified executable checkpoints are `6ab3297` (169 items/120 mutants) and `ec994d7` (173 items/122 mutants). No network activation, full reusable workspace, allocator-level capacity guarantee or end-to-end resource proof is claimed.

#### V16b.3b.4b — repair ineffective field-induction mutation

Exact candidate d9e9b1946fe1210f67c1e64dfe00f73ea0e6259d:
Rust workflow 50084460833 passed (including etcd oracle); formal
workflow 50084460979 passed SMT, Coq, source closure and positive
application verification (183 verified, 0 errors). The mutation
gate failed: 123/124 proof rejections. The sole accepted mutant
was v16_batch_field_induction_skips_step, exit 0, 183 verified,
0 errors. Raw failed job 154413615077 and preserved evidence:
https://github.com/ltseng3/rabia-rs/actions/runs/50084460979/artifacts/17131558247
SHA256 28bd0046e6d8735c20a01fbafab0ffec391bb2d3dab9b0ee0f94fcda153d1faa.

The mutation deleted a proof-only call to step_fields_bounded but
left the actual inductive assertion, trace relation and contracts
unchanged. SMT still proved the obligation. This is an ineffective
negative control, not an observed violation of executable semantics.
Replace only this newly introduced control with
v16_batch_field_preservation_ignores_input_bounds, which mutates
the preservation relation to omit the bounded-Put-input antecedent.
The resulting universal preservation claim is false: e.g. an empty
application, key_max=1, value_max=1, a valid one-byte key and
two-byte Put value, with generous application byte limits, produces
a successful Put that violates the claimed value bound. The ordinary
Application accepts such inputs; only the canonical owner enforces
negotiated maxima. The original relation must remain conditional.
The independent executable mutant v16_canonical_input_accepts_oversize
also remains, and was rejected in the prior run.

Only checks/check_verus_mutations.py and README.md change in this
correction. All original 118 controls and all other new controls
remain intact; 124 total, same rejection criterion (nonzero exit
with genuine Verus proof error), same toolchain and resource limits.
No executable code, actual theorem, assumptions, source closure,
performance or resource accounting changes. Do not consider the
replacement qualified until the complete exact-source suite rejects
it and the other 123 controls. No CloudLab rerun needed for a
mutation-only correction.

## V16b.3b.4c — shared canonical origin and non-origin owner (candidate)

Parent 2bccdd108713677d7d6ad894e281c406aafeb80f. Audited its
formal run 50087305220: 183 verified, 0 errors, source closure,
124/124 proof mutations rejected, replacement mutation rejected
with 182 verified and 1 error. Artifact 17131968406, SHA256
1163af749e22c4c87679a538935350dd13392509d2d105cfa8090d19cbf4112b.
Parent executable identical to d9e9b194 (Rust run 50084460833).
This increment keeps the legacy point runtime unchanged.

- CanonicalOrder::install_full checks actual Put lengths and invokes
  the existing verified full installer on the same private
  OrderedApplication used by install_discard. Proves preservation
  of the logical field invariant. New proof mutant bypasses the
  full-route field check; require 125 proof rejections.
- CanonicalApplication (compatibility alias CanonicalNonOrigin) owns
  exactly one immutable policy and application/cursor/replay set.
  PreparedOrigin admits one original canonical body under a group
  budget and pins its assigned BatchId/policy. No merge or split.
  On decided origin work, compare complete immutable bytes, exact
  batch identity and policy before installation (not merely shape).
  Borrow normalized operations from the same admitted command.
  Pair each actual full result with its original reserved position,
  validate bounds and encode, then release decoded/position owners.
  Replay produces no second reply. Both routes fail-stop on unexpected
  boundary error; ordinary deterministic errors are encoded normally.
- OriginReplies uses an exact-capacity encoded-frame owner array and
  separate shared group credit, declared after frames so destruction
  order is correct even after partial writes or cancellation. Borrowed
  frames only, no raw allocation escape. Keep the decoded command pin
  throughout destruction of the full-results array. Account for new
  group-owner structs conservatively per position; existing
  EncodedReply element units are used for that array. One group permit.
- Tests reject same-shape swapped bytes and wrong BatchId before
  slot advance, check reply framing, Busy while output is held,
  credit release on output drop/replay, and alternating routes on
  the same cursor. Actual writer integration remains open.

Tradeoffs: byte equality and full origin result materialization cost
CPU and retain full batch results during encode. No extra semaphore
acquisition or synchronous writer I/O. Fixed stack descriptors and
extra per-group owner overhead are conservatively accounted.
No physical state/backing transfer guarantee, creation-time actual
capacity theorem or live canonical network service yet. The caller
must establish genuine order provenance, exact immutable body binding,
negotiated peer identity, independently credited ingress, and correct
recipient mapping. The adapter is not a replacement for the runtime
router. No distributed throughput claim or performance threshold change.

### V16b.3b.3b — recycle one non-origin Put change descriptor across slots

Parent 1fc7008b3d327b9d0b0dc1ae889ce1e5272b2305 (initial
origin integration). CanonicalOrder now owns a private DiscardScratch
with optional Vec<Change>, empty between operations and slots.
It starts with no allocation, lazily requests a single Change slot
on the first non-origin Put, and passes the array to the existing
verified put_reusing_changes used by the point kernel. Successful
Put consumes its full logical outcome and clears all Change owners
before recycling the empty allocation. Failed Put may destroy it;
the next Put requests a new single slot. Empty/replay/Range/Delete
do not alter this scratch. Full origin install still uses the
unmodified full outcome route. The older discard installer delegates
with ephemeral scratch for its tests/other internal callers.
The verified batch trace and all application outcomes remain exact;
the private invariant includes scratch emptiness. Update the
existing wrong-offset mutant to its actual lookup and add a mutant
that leaves Change owners in the reusable array; require 126
genuine proof rejections total. Add a test checking lazy allocation,
empty descriptor storage, observed single capacity and same
allocation address across successful Put, count-only Range and replay.

Tradeoff: removes repeated single-change allocations on successful
non-origin Put sequences (also across batches), preserves full
state-dependent validation and adds no lock/credit wait. Retains
one empty allocation per canonical owner; no retained keys/values
from scratch. Failed Puts can lose reuse. This is a requested
single-slot bound and an executable allocator-specific test, not
a Verus theorem about reported Vec capacity. Broad Range/Delete
workspace reuse, actual physical capacity enforcement and current
state/history backing-transfer accounting still open. No latency or
throughput measurements yet; no new assumptions or policy changes.

## V16b.4a — private TCP integration fixture (candidate; normal service disabled)

Parent 2d4c830270b381b6caf328f7acbf47cd647bea7d passed the
positive application proof, both Rust profiles (134 library tests),
TCP/etcd and source closure at inspection; full mutation gate still
running. Initial origin 1fc7008b and scratch 2d4c8302 had rustfmt
violations in new adapter; scratch also had collapsible_if lint.
Apply exact formatting and use equivalent tuple pattern for scratch
clear; preserve its negative control anchor.

The new runtime/v16_canonical.rs is a private, explicitly test-only
activation route through serve_mode(Some(policy)). Normal public
serve always passes None: no environment variable enables the
canonical backend in rabia-server. The ignored canonical_test_replica
unit-test entry can run on each exclusive experiment host; fixed
semantic policy K=64,V=4096, scan/delete=128, response=512 KiB,
change=1 MiB, body=1 MiB, max operations=128. Test-only ingress
magic is 00 00 R16C, then u32 body length + exact V16 command;
R16 result frames include their u32 length. Group-level pre-order
refusal is length=1/tag 3 Busy or 4 TooLarge. Invalid frames close
the connection. No automatic retry of ambiguous outcomes. Legacy
scalar and RC01 transports remain separate and unchanged.

Actual peer service, policy descriptor checks, lane workers, Orderer,
and Merger/global slot queue are reused; no new consensus or
recovery semantics. One whole validated group per consensus batch:
pre-reserve retained body, operation/byte admission, bounded input
queue and reply credit; create UnassignedOrigin, router consumes
it into PreparedOrigin at sequence assignment; validate complete
final bytes/count/identity before registering and publishing.
No split/coalesce or legacy binary merge. A private pending map
bounded by admission operation credits couples body, assigned ID,
reply sender and credit. Mutex is held only for insertion/removal,
not application/encoding/await. One authoritative CanonicalApplication
uses origin install for local registrations and discard for nonlocal
decisions, including empty/replay. Unexpected unregistered first
local application or wrong slot/body is process-terminal, never
an invented result. A canceled receiver does not cancel ordered work.
Origin reply group transfers to one oneshot; bounded stack iovecs
write the complete already-ready FIFO, advance on partial writes,
fail on zero, drop group on timeout or connection failure. Unit test
uses real Tokio duplex short writes, timeout and broken pipe to check
wire bytes and reservation reuse. No lock or writer wait in apply.

Scope: this is a test executable route using the actual runtime,
not authorization to enable general serving; V16b.3b actual
application capacity enforcement, broad workspace reuse, current-state
backing transfer and integrated physical accounting remain open.
Do not claim end-to-end refinement, production readiness, or
distributed performance acceptance. Extra group pending-map lock,
whole-body validation, no merge, full-result materialization and
encoding on application owner can limit high-throughput tests;
one group permit, no per-position queue, no writer semaphore wait.
Input and pending metadata are bounded by queue/admission counts
rather than a proved byte bound. Peer transport/retained history
uses existing resource model. Further writer/pressure/catch-up
testing and actual CloudLab evidence required.

### Private canonical TCP smoke driver and initial integration correction

Initial b20df760 passed the positive Verus gate/source closure,
but Rust failed to build the new runtime module: MAX_BATCH was
not imported; rustfmt also reported four wrapping differences.
Apply the missing import and exact formatter diff. This is not
a failed application theorem. Origin intermediate 1fc7008b
passed 184 verified, 0 errors, all 125 mutants and source closure
(formal 50092469425, artifact 17134857303); Rust formatting was
not yet accepted there. Subsequent exact CI remains mandatory.

checks/canonical_tcp_smoke.py exercises the actual private fixture
processes, TCP peer transport and R16C client ingress. The
independent Python expected-byte oracle checks metadata, key/value
identity, same-shape operations, keys-only vs empty value, broad
Range/DeleteRange, count-only and bounded Range, exact operations,
128-op batch, ScanLimit at 129 keys, unchanged state on failure,
TooLarge with subsequent success on the same connection, disconnect
after first confirmed frame, malformed trailing bytes, and final
ordered reads through all replicas. No ambiguous retry. Local mode
starts and stops only its own subprocesses, captures logs on
failure, and uses fresh loopback ports. The Rust library test invokes Python 3 with the currently built test
binary for 3 replicas/1 lane and 5 replicas/4 lanes in both existing
CI profiles (no workflow-file change required); optional --crash-one stops its own replica
0 after a confirmed write, never restarts it. This is a finite
process-history test, not an end-to-end linearizability/liveness
proof or benchmark.

Local (or single exclusive CloudLab host, pinned toolchain):
```sh
python3 checks/canonical_tcp_smoke.py --cargo "$HOME/.cargo/bin/cargo" --replicas 3 --lanes 1 --out /path/to/new/log-directory
python3 checks/canonical_tcp_smoke.py --cargo "$HOME/.cargo/bin/cargo" --replicas 5 --lanes 4 --out /path/to/another/new/log-directory
```

For multi-host experiments, build the exact same test binary on
each host with cargo +1.99.1 test --locked --release --lib --no-run
--message-format=json (select compiler-artifact executable for
rabia_rs, profile.test=true). Use the same fresh cluster config
(peer/client addresses) and unique replica IDs, and launch the
test binary directly:
```sh
RABIA_CANONICAL_TEST_CONFIG=/absolute/cluster.conf \
RABIA_CANONICAL_TEST_ID=0 \
RABIA_PIPELINE_LANES=4 RABIA_CONSENSUS_WORKERS=4 \
RABIA_WEAK_MVC_ALL=0 RABIA_V16_POINT_BENCH=0 \
RABIA_CANONICAL_TEST_REPLY_BYTES=67108864 RABIA_STATS=1 \
"$TEST_BIN" --ignored --exact runtime::v16_canonical::tests::canonical_test_replica --nocapture
```
Use ID 1..N-1 on the other replicas, identical deterministic
policy and lane configuration. Client:
```sh
python3 checks/canonical_tcp_smoke.py --remote-config /absolute/cluster.conf
```
Remote mode never starts/stops servers and assumes a fresh empty
cluster, no concurrent unrelated clients, and default 64 MiB
reply budget (or --skip-pressure). Preserve all logs and exact
revision; stop only the fixture PIDs you started. No test of
recovery/restart. Do not activate regular rabia-server for
canonical traffic. Run these experiments only after exact CI is
green. No measured throughput or accepted physical-resource
milestone is claimed.


### Verification evidence for this increment

The non-origin scratch intermediate 2d4c830270b381b6caf328f7acbf47cd647bea7d
completed the formal workflow 50093178610: 186 verified, 0 errors
for the executable application, source closure passed, all 126
negative proof mutations rejected, Coq and SMT passed. Evidence
artifact 17134608310, SHA256
5a2f8ef181d5a247c5ce31008d07944dd58b90f63f14ddefbc35ae58b1b31121.
The runtime candidate 904540059832baae085cfd7ffca99f8961c01831
uses the corrected import and formatting and adds the 3/5-replica
TCP scenarios to the existing Rust library test gate. Rust workflow
50095724098 completed Test debug successfully at inspection;
formal workflow 50095724017 completed the positive executable
application and accounting checks successfully. The remaining
release, lint, regression and full mutation checks must be green
before treating this exact executable as accepted. README-only
follow-ups do not change this executable. No multi-host execution
or physical-resource acceptance is implied by these CI results.

### V16b.4a — exact CI and CloudLab correctness qualification (2026-12-17)

Qualified for finite private-fixture correctness experiments, not
production canonical activation or physical-resource acceptance.
Exact executable 904540059832baae085cfd7ffca99f8961c01831.
Rust workflow 50095724098 and formal workflow 50095724017 both
passed. Raw Rust job 154453830302: 136 library tests passed, zero
failed, two ignored in each debug/release profile; both canonical
3/5-replica TCP scenarios and writer lifetime tests passed in both.
89 Python harness tests, existing TCP smoke, fmt/Clippy and pinned
etcd oracle passed. Raw Verus job 154453830208: 186 verified,
0 errors, source closure, 126 distinct REJECTED (proof error)
mutations and no unexpected acceptance. Coq and SMT passed.
Evidence artifact:
https://github.com/ltseng3/rabia-rs/actions/runs/50095724017/artifacts/17137047591
SHA256 de3a5b1b2a2aa1d4f75629ba30c8b98ad9b57923df940006f0545ed8c5996c74.

Owner-provided CloudLab A archive v16b4a-20261217T161112Z.tar.gz,
SHA256 e42ed5f33a6e4e97fa1796756f31754840be312bc6e1c4b56af1b4f005939409.
Independent process / loopback TCP smoke results (not physical
network throughput):

| Replicas | Lanes | Groups | Confirmed frames | Final revision |
|---:|---:|---:|---:|---:|
| 3 | 1 | 14 | 156 | 138 |
| 3 | 4 | 14 | 156 | 138 |
| 5 | 4 | 16 | 160 | 138 |
| 5 | 16 | 16 | 160 | 138 |
| 3 (one crash-stopped) | 1 | 13 | 154 | 138 |

All five PASS; 786 confirmed frames. The initial multi-host
deployment archive v16b4b-20261217T162306Z.tar.gz contained
successful build/deployment but no workload, replica logs or PASS.
Do not count it as a test. Likely controller stdin consumption by
SSH in a heredoc. Retry used regular script file, ssh -n, fresh
cluster ID/ports, exact executable checksums, process-specific
cleanup/watchdog and explicit JSON PASS validation, not exit code
alone. /absolute/cluster.conf in the earlier instructions denotes
a placeholder; generate and distribute an actual config first.

Owner-provided physical B archive v16b4b-retry-20261217T163201Z.tar.gz,
SHA256 a74aa9bf2ff411a686338c24ce9b5f4c082ac55f95b555bea94f9e92f85789df.
Audited raw logs, revision, preflight, config, readiness, route
and client/status files. Three distinct physical replicas on
10.10.1.1/2/3, controller source 10.10.1.5, private Ethernet
interfaces, peer/client ports 19370/19371, four lanes/four
workers, majority mode, 64 MiB reply budget, identity sampling
every event. Same binary SHA256
73ae9720d23ffcaee15e823abaa20006ccc3c361abc9c60257bc1f72dad1417d
checked successfully on all hosts. Client PASS, 14 groups,
156 confirmed frames, final revision 138, pressure=true,
crash_one=false, client-pass=1, experiment.exit=0.
This makes six successful CloudLab smoke runs and 942 confirmed
frames total. Only B exercised separate physical machines.

All three last per-lane identity snapshots agree: lane 0/1/2/3
known and installed=3/4/4/2 respectively, uninstalled=0,
peak_uninstalled=1 each, no terminal/conflict/capacity failures.
Each replica logged 230 sampled validations, 104 lookups;
cumulative validation ns 309944/292467/296354 (replicas 0/1/2).
These are tiny cumulative smoke samples, not throughput/latency
benchmarks. No fatal/panic/error lines found. Replica 0 has no
aggregate rabia_stats snapshot (sampling/cleanup boundary);
do not infer its aggregate counters from other replicas.

| Last aggregate counter | Replica 1 | Replica 2 |
|---|---:|---:|
| Installed/applied/merged slots | 31 | 31 |
| Nonempty / empty | 13 / 18 | 13 / 18 |
| Executed operations | 157 | 157 |
| Local fast / slow | 31 / 0 | 31 / 0 |
| Peak / final merge buffer | 4 / 0 | 4 / 0 |
| Out-of-order arrivals | 13 | 14 |
| Admitted / rejected ops | 141 / 128 | 10 / 0 |
| Submitted batches | 6 | 5 |
| Replay / outbound drops | 0 / 0 | 0 / 0 |
| Live admission / outbound bytes | 0 / 0 | 0 / 0 |
| Retained client charged B | 4733 | 1128 |
| Retained peer charged B | 4445 | 4445 |
| Catchup requests / decisions / pages | 21 / 0 / 0 | 21 / 31 / 4 |

157 executed includes the unconfirmed second response in the
deliberately disconnected group. Do not sum replicated execution
counts. Catchup counters show traffic, not a controlled recovery
qualification or proof of installed learned decisions (learned=0).
13 successful writer group diagnostics across all origins:
replica 0: 2 groups/300 B/2 calls; replica 1: 6/2960 B/6;
replica 2: 5/428 B/5. Total 3688 framed result bytes, 13
successful write_vectored invocations (one per group including
2304 B 128-op result). These exclude refusal writes and do not
prove client delivery of all frames or kernel syscall counts.
Retained-body counters are modeled charges, not physical heap.
No reply-budget occupancy, allocation count, RSS, sustained
throughput, application latency or encoding CPU measurements.

Next: complete bounded physical allocation and broad reusable
scratch/current-state ownership gates in parallel with an
instrumented, bounded Rust canonical workload generator and
safe multi-host controller. Start with matched three-replica
point/mixed baselines and small concurrency/group-size sweep,
then broad/keys/count-only shapes and five replicas. Preserve
independent state/ingress/history/delivery charges and exact
semantics; no production activation or performance acceptance
from these finite smoke results. README-only evidence update.

## V16b.3b.5b / V16b.6a — opt-in decoded-value backing domain and sampled stages (candidate)

Parent c1de3a0022c32b4e0320d42184adaef9e6af3584; prior
qualified executable 904540059832baae085cfd7ffca99f8961c01831.
Private fixture only: RABIA_CANONICAL_TEST_VALUE_BYTES=0 (default)
retains the prior behavior; a nonzero local capacity activates a
separate BytePool for independent decoded Put value allocations.
Reserve length plus existing 192 B accounting overhead before
allocating; exact_vec checks reported capacity. publish_unique tracks
the actual shared owner by Weak without content deduplication.
The same pool is used for local pre-order decode and remote
post-order decode. Shared backing stays tracked through state
installation and any later image owner, until all strong owners
are gone and lazy collection reclaims charge. Existing reply
charges are deliberately not discounted. No local wait; pre-order
exhaustion refuses admission as Busy; post-order exhaustion is
the existing fatal boundary error, not an application error.
This is an opt-in local experiment capacity (not negotiated state
limit, no change to deterministic policy or recovery). Configure
generously; never assume availability if it is exhausted.
Inline materialized images, key/index storage, allocator overhead,
and broad execution scratch are NOT covered by this domain.
Tracking metadata is charged by existing allowance, not a proved
physical bound; lazy collection can scan many expired records.
No general cross-domain ownership theorem claimed. Verified
application source and all 126 proof controls unchanged.
Unit test covers equal-value independent allocations and credit
survival across simulated state/response ownership transfers.
Command encoder requests exact buffer capacity and checks the
final reported length/capacity, but bulk inserts still need an
explicit no-growth construction audit; raw production ingress
and decoder already use exact capacity + single-element push.

RABIA_V16_SAMPLE_EVERY=N samples origin install and completion/
encoding separately, nonorigin decode/normalization and execution,
and per-connection write groups. Origin stage logs report actual
framed bytes versus conservative group charge. Writer samples
include instantaneous reply semaphore used bytes (not peak).
Sampled backing pool snapshots retain existing bounded prefix
semantics, not full live value accounting if incomplete. Sampling
disabled by default; no timestamp calls on unsampled origin
stages. Timing includes caller-side checks/loops as labeled, not
exclusive CPU time. Eprintln and pool scans perturb sampled runs;
compare disabled and sampled trials separately. No allocation
count, actual application Vec capacity enforcement or broad
reusable scratch closure yet. Exact CI required.

## V16b.6b — native closed-loop canonical exact-key load (candidate)

src/bin/rabia-canonical-load.rs is an experimental Tokio generator
for the private R16C fixture. No changes to the ordinary client,
server mode, negotiated policy or consensus. One connection per
logical client, one outstanding group, statically disjoint 16-byte
keys per client and position, prepopulate before warmup, prebuild
four command patterns using shared codec (no serialization in
measured loop). Exact Range and no-prev Put; mixed alternates
per-position parity and alternates group pattern after successful
completion (including group=1). The independent strict reply
parser checks frame kind, key/value bytes, metadata, count/more,
monotonic per-connection revisions and exact per-key versions;
rejects unexpected deterministic errors, malformed/trailing
responses, mid-group refusals, timeouts/EOF without retry.
Only explicit pre-order Busy/TooLarge counted as refusals;
1ms backoff. Initialization retries Busy with bounded time.
A fresh isolated cluster is required; no competing clients using
the same load keys. This is not a general linearizability oracle.

One common monotonic measurement interval per generator process.
Group sent in interval and fully received by its end counts as
completed; late completions reported separately, no ambiguous
partial group accepted. Warmup-crossing groups excluded. Group
latency histogram 25 us bins through 102.4 ms plus explicit
overflow, pooled across clients; p50/p99 null if overflow.
Report operation counts, not groups, for throughput and refusal
metrics; latency is group round trip (all positions same send
time, no per-position claim). Fixed histogram per connection,
bounded 1024 clients/128 operations/4096 value bytes and capped
duration; client memory/CPU may constrain throughput. Closed-loop
data is not fixed offered load or coordinated-omission-corrected.
Client parser and histogram unit tests included. No performance
results claimed until exact-revision CI and CloudLab evidence.

Initial backing candidate 9f03cc8b passed both Rust test profiles,
the etcd oracle and positive reviewed-index proof; Rust quality
run 50103689212 failed exact rustfmt and a collapsible_if lint
in sampled pool reporting. Apply the exact four formatting
diffs and equivalent let-chain. No semantic or proof change.
Full formal 50103689231 was running at first inspection.

### Native-load CloudLab controller

experiments/canonical_load.py is a separate bounded test controller
for the documented three physical replicas (nodes 0--2, node4
load generator). Defaults to dry-run; explicit --execute only
on exclusive hosts. Builds exact fixture and native client once,
copies identical fixture bytes with checksum verification, checks
controller private route and replica private addresses/distinct
boot IDs. Unique deployment/trial directories, fresh config and
state per case, no blanket kills, SSH -n/DEVNULL, watchdog and
targeted executable-identity cleanup; uncertain cleanup aborts
the sweep. Retains files on hosts for diagnosis, no remote
deletion. Captures logs, exact revision, binary checksums, client
histogram, trial settings, raw /proc status/stat (RSS high-water
and cumulative CPU ticks, not exclusive interval CPU), client
/usr/bin/time -v and topology. Requires unique explicit PASS and
consistent counters/histogram, never accepts exit zero alone.
No unrelated traffic or same key namespace; no five-replica
physical support yet. --local exercises three processes on one
host and is not physical throughput. No automatic archive on
failure; preserve the whole --out directory including partial
evidence, and package from the shell.

Initial suggested node4 run (after CI green, clean worktree):
```sh
OUT="$HOME/canonical-load-$(date -u +%Y%m%dT%H%M%SZ)"
python3 experiments/canonical_load.py --out "$OUT" \
  --case 4,32,16,8,mixed --case 16,128,64,8,mixed \
  --case 16,384,64,8,mixed
python3 experiments/canonical_load.py --execute --out "$OUT" \
  --case 4,32,16,8,mixed --case 16,128,64,8,mixed \
  --case 16,384,64,8,mixed
tar -czf "$OUT.tar.gz" -C "$(dirname "$OUT")" "$(basename "$OUT")"
sha256sum "$OUT.tar.gz"
```
Default 512 MiB reply budget (larger than smoke), value-pool and
stage sampling OFF. Run a matched second invocation at one
representative case with --sample-every 128 and separately
--value-pool-mib 512, preserving all settings. Do not compare
sampled/unsampled runs as identical. Constant values/prebuilt
command bodies intentionally reduce client encode overhead but
can favor existing retained-body dedup; not a representative
variable-value workload or a matched open-loop legacy benchmark.
Initial results guide the next performance step; no thresholds
changed. Actual broad application Vec capacity and scratch
enforcement remain open; no new proof trust or changed theorem.

### Follow-up actual backing ownership and construction checks

Add a test using the actual canonical installer: a 32-byte heap
value remains charged after releasing the origin's full reply
reservation; pre-order pool refusal returns reply credit;
non-origin pool failure occurs before slot consumption; an
ordered non-origin Delete with previous image releases the last
state/image owner so subsequent collection can reserve the bytes.
The public fatal-boundary behavior is unchanged. The private
3/5-replica TCP test suite adds a 3-replica/4-lane run with
1 MiB independent value pool. Sampled origin result descriptors
now report actual reported Vec capacity times element size
(full result array + changes + Range/Delete response vectors);
this is a simultaneous retained descriptor total before encoding,
not a peak transient allocation measurement or backing total.
Reject an unexpected full result-array capacity at the boundary
before encoding. This is a post-construction guard, not a proof
that excess capacity could not have been allocated. Existing
per-position checks remain. Command body builder now uses
single-element push everywhere within the exact reserved length
instead of bulk extend. No verified-source change or new trusted
capacity contract. Pinned Rustfmt corrections for the generator
included. Controller captures partial output on timeout, checks
hash failure before ldd, allows explicit local existing-binary
test mode on a dirty tree (never physical deployment); all
physical runs still require clean tracked source.

### Native client I/O and changing-value refinement

Use 64 KiB BufReader per connection to amortize framed TCP reads
without unbounded buffers or pipelined requests. Prebuilt request
layout retains checked Put-value offsets. Before each group patch
only the first min(8,value_bytes) bytes to the next per-key
version, using the low-order big-endian bytes. Expected Range
value is regenerated from the last successful version. An
explicit refusal leaves versions unchanged. The rest of each
value is fixed. This avoids identical successive write-bearing
bodies for value widths >=8 (shorter widths wrap) and still
avoids per-group serialization/allocation. Exact read-only bodies
necessarily repeat. Unit test decodes all four patched patterns
at 1/8/256/4096-byte values and checks original positions/bytes.
The client pays bounded per-Put patch work and retains up to
64 KiB read buffer per connection; client CPU/RSS still needs
measurement. This supersedes the constant-value limitation for
write-bearing groups in the earlier candidate description.

### Exact native generator process gate and controller controls

Move the native client implementation to src/v16_load.rs, with
a thin ordinary binary wrapper. This lets the ignored private
fixture client subprocess use the exact same generator under
Cargo's ordinary debug/release test gates without a nested Cargo
build or a guessed stale executable. Add a fresh three-replica,
four-lane, 4 MiB value-pool scenario (6 clients, group 4,
256-byte values, mixed, one-second measurement). Require
explicit PASS, positive completions, exact response/metadata
validation and consistent histogram/counters. This is functional
load smoke, not CI performance qualification. The ordinary
server cannot activate the private server fixture.
The controller adds unit tests for bounds, explicit PASS and
accounting, non-mutating dry run, process-specific cleanup and
partial timeout evidence. Local helper commands run in their
own process group so timeout/interrupt kills their children
(e.g. /usr/bin/time's generator), not just wrapper. Remote
server processes remain separately watchdog-bounded and
identity-cleaned. Applied prior exact rustfmt diff; initial
aaa954f7 had 138 passing library tests in both profiles,
the new real backing lifetime test and three TCP scenarios
(including opt-in pool), strict Clippy and etcd passed, but
rustfmt failed. No new proof obligations or trust changes.

### Verification checkpoint and first physical-load plan

Initial backing candidate 9f03cc8b421ea4d723fecafdb5d2988f56d80776
completed formal workflow 50103689231: 186 verified, 0 errors,
126 proof mutations rejected, source closure, SMT and Coq passed.
Artifact 17141386441 SHA256
7cc13cbd5abbc56cc00687fc5b266f964582aa025b3dec94da6a3f6843623055.
Native generator intermediate 20ef67dc similarly passed complete
formal 50104132677 (186/0, 126 rejected, artifact 17140961664).
Integrated candidate cdd505e99e9c60e471c20923df7715baa55d242e
Rust run 50106292213: 142 library tests passed, zero failed,
three ignored in each debug/release profile. 94 Python tests
(including five new controller controls) passed. Both native
process smoke runs passed with zero explicit refusals and
6,092/34,512 completed ops respectively, on one shared CI runner
for one second (debug/release; not a benchmark comparison or
physical throughput result). Actual backing lifetime test,
canonical smoke with and without pool, old regression tests,
Clippy and etcd oracle passed. Only one rustfmt line wrapping
diff remained; apply exact correction here. Positive application
proof and source closure passed at inspection; full exact-source
mutation suite still required. Verified application source,
reference locks, theorem statements, reviewed exclusions and
all 126 proof controls unchanged.

First physical exploratory trials after exact CI green:
three replicas, 16 lanes, four consensus workers, four server
client-I/O workers, four generator workers on node4, group 64,
8-byte values, mixed, 32/128/384 clients, 2s warmup + 5s measured,
512 MiB reply budget. Separate matched 128-client/group64/16-lane
256-byte mixed trials with sampling off/pool off, sampling 128/pool
off, sampling 128/512 MiB value pool. No CPU pinning in this
initial controller; not a matched legacy V16 point performance
qualification. Fresh state per trial, unique per-key version
prefixes, no open-loop offered-rate claim. Preserve raw histograms,
RSS/CPU snapshots, sampled stages and all refusal counters.
Actual creation-time application-vector capacity enforcement,
broad Range/Delete scratch reuse, key/index and inline-image
backing accounting, proof of full physical domain and independent
review still open. Keep production canonical serving disabled.

### V16b.6b — first physical canonical load evidence (2026-12-17)

Exact executable 9aafe3ea2f364a3cc53295cae06bbe6d4785dff0.
Rust CI 50106969411 (job 154493448387), formal CI 50106969502
(job 154493448846) completed successfully. Raw logs: 142 library
tests passed, zero failed, three ignored in both profiles; 94
Python tests, native process smoke, backing lifetime test, old
regressions, fmt/strict Clippy, etcd oracle, Coq and SMT passed.
186 verified, zero errors, source closure and 126 distinct
genuine proof-error mutation rejections, no unexpected acceptance.
Formal artifact 17143436099 SHA256
d9437b3202aef1437b61230edacb99a6d60d4869df53e5262b71c832081a8071.

Owner archives independently inspected:
canonical-scaling-20261217T165603Z.tar.gz SHA256
7632bd7e09d5d7af7e4f3d2f18ff0855a480753b5a44da06517ce337e18ebd63;
canonical-resources-20261217T170513Z.tar.gz SHA256
d0461249e20e545af536101a4d6678a3509ce483f16e880045f544476aaf4fe8.
All six trials use exact revision, same fixture SHA256
9f7ccc29a99e6f643e6f2970c72f313fef0c7445f4a268ce0715967f65ec64f2
and load SHA256
25470589925d6f4033d1e9b822c53f42855d95be9fd43db8a67421c3b717b3c6.
Three physical replicas 10.10.1.1/2/3, controller 10.10.1.5,
private route, verified remote binary checksums, 16 lanes, four
consensus/client/peer workers each and four load workers, 64 ops
per group, mixed, 2s warmup + 5s measured, 512 MiB reply budget.
Fresh cluster per trial; cleanup.json empty in every case.
No CPU pinning or repeated measurements. Native client confirms
all completed group's exact key/value/metadata responses;
closed-loop, not offered-load or end-to-end proof.

| Value B | Clients | Sampling / pool MiB | Outcome | Completed ops | Late ops | ops/s | Group p50 ms | p99 ms | Max ms |
|---:|---:|---|---|---:|---:|---:|---:|---:|---:|
| 8 | 32 | off / 0 | PASS | 5879424 | 2048 | 1175884.8 | 1.625 | 3.825 | 53.762 |
| 8 | 128 | off / 0 | PASS | 6235968 | 8192 | 1247193.6 | 6.025 | 18.800 | 59.435 |
| 8 | 384 | off / 0 | PASS | 5851200 | 24576 | 1170240.0 | 18.150 | 54.350 | 162.337 |
| 256 | 128 | off / 0 | FAIL EOF | NA | NA | NA | NA | NA | NA |
| 256 | 128 | 128 / 0 | FAIL EOF | NA | NA | NA | NA | NA | NA |
| 256 | 128 | 128 / 512 | PASS | 2260992 | 8192 | 452198.4 | 9.200 | >102.4 | 1293.814 |

Four accepted trials, 20,227,584 measured completed operations;
all accepted cases zero Busy/TooLarge, histogram/count consistency.
Both failures UnexpectedEof (client exit 1; elapsed 35.69/35.78s),
no PASS/result.json/proc snapshots. Cannot derive throughput from
their cumulative replica execution counts or infer loss of a
committed update. No ambiguous retry. No fatal/panic lines observed.
Likely client close after 30s server reply deadline during stalled
ordering; exact close reason unlogged and not established.
Backing run p99 null because 615/35328 groups (1.741%) overflow
102.4ms histogram; 384-client 8B run 297/91425 (0.325%) overflow,
p99 still computable. 32 clients deliver 94.3% of observed peak
with much lower latency; 128 vs 32 +6.1% throughput, 4.9x p99;
384 vs 128 -6.2% throughput, ~2.9x p99. Not an optimality claim.

Last aggregate snapshots (replica 0/1/2) and observed resource
peaks (not synchronized; may be earlier than cleanup):

| Trial | Executed ops per replica | Outbound drops per replica | Future count drops per replica | Peer-retained refusals per replica | Max sampled retained-peer B |
|---|---|---|---|---|---:|
| 8B/32 | 8153600 each | 0/0/0 | 2284/0/0 | 0/0/0 | 518281137 |
| 8B/128 | 8802560 each | 0/0/0 | 0/0/0 | 0/0/0 | 506346501 |
| 8B/384 | 8177856 each | 0/0/0 | 9962/0/0 | 0/0/0 | 503738145 |
| 256B/control | 4221504/4221504/3356288 | 386140/347711/12597 | 118883/0/29657 | 0/0/23022 | 536863354 |
| 256B/sampled | 3853312/3853312/3355648 | 332172/364479/13205 | 42742/80642/0 | 0/11210/20610 | 536863354 |
| 256B/pool | 3239296 each | 3189/5070/15358 | 24366/21455/145 | 0/0/0 | 535401616 |

Counts from last rabia_stats, not terminal counters; subsequent
drop notices can be higher. All 256B trials hit or approached
64 MiB outbound queue byte ceiling on every replica; failed
runs almost filled 512 MiB retained peer pool and had refusals.
Control catchup decision counters 312169/334053/26203, sampled
321534/316847/31281 vs backing 8151/10007/12895. These count
traffic, not distinct learned/installed decisions. Failed runs
show divergent progress snapshots, not evidence of divergent
state at the same slot. 8B/384 local-fast imbalance is striking
(2314/138111/139476; learned 137257/1470/93); not proof of
a safety violation. Accepted runs last snapshots agree on
installed/executed counts and zero live admission bytes,
zero replays. Replica VmHWM KiB 8B/32 346740/405940/432972;
8B/128 408796/422660/476376; 8B/384 420256/367880/466056;
256B/pool 758304/821100/952972. No failed-run memory snapshots.
Client CPU incl setup/warmup/drain 124% at 8B/128 and 61%
at 256B/pool, not evidence of client-core saturation. No NIC
counter/link rate measurements, per-thread CPU or queue timing.
Do not infer wire bandwidth saturation or causal overhead.

Pooled sampled stage medians/p99 (us; all replicas, whole trial,
not measurement-only, potentially correlated with slots):
256B sampled (failed) origin apply 29.127/85.326 (474),
encode/complete 60.931/141.271 (474); nonorigin decode
27.352/71.066 and apply 28.550/70.068 (884 each).
256B pool (PASS) origin apply 42.887/102.199 (397),
encode 60.426/171.123 (397); nonorigin decode 50.093/136.345,
apply 30.994/79.344 (794 each). Samples include warmup/setup
and are not matched isolated costs. No overhead estimate:
both controls failed, pool run passed with severe tail/drop
behavior. 341 sampled successful writes in pool case each
one write_vectored invocation, median 48.040us, p99 115.492us
(sampled failed run 424 one-call writes, median 48.610us).
Typical group descriptor cap bytes 10752, encoded 11296,
reserved 1255968 (~111.2x encoded; not RSS ratio). Max sampled
reply occupancy 54006624 B (~51.51 MiB, 10.06% of budget).
Not a true peak. No reply capacity pressure evident here.
Value-pool 1191 snapshot attempts, 79 busy, 1110 incomplete
and only two complete; max reported charge 535449600 B,
median 191808512 B. Do not interpret incomplete live/expired
prefix as full totals. Per 256B allocation 448B modeled charge,
live current-state payload alone for 8192 keys = 2 MiB per
replica; lazy dead-owner bookkeeping and other live owners
can dominate charges, not directly physical heap. Collection
under the pool lock when capacity is reached is a plausible
stall contributor; need measure actual scans and duration.

Next priority: explain and eliminate 256B transport/recovery
stall before tuning application/encoding or sweeping 4KiB.
Instrument per-peer queue occupancy/age, enqueue failure by
message kind, retained-pool live/expired/reserved/collection
cost, catchup useful vs repeated bytes, progress lag and actual
connection-close reason; collect per-interface bytes/drops,
link rate, per-thread CPU and failure-time RSS independently
of client PASS. Use fresh isolated clusters and repeated
256B mixed 16/32/64/128-client short sweeps at same original
settings before controlled local capacity changes (no changes
to recovery/threshold semantics). Compare only matched
successful trials; separate instrumentation off/on and pool
off/on. Preserve no-retry and process-specific cleanup.
Do not blindly increase buffers or timeout to hide failure.
Investigate bounded amortized reclamation of expired unique
value records, independent of live history limits. Then optimize
origin result materialization/encoding and broad workspace
with proof controls. No production canonical activation,
sustained performance acceptance or full physical proof.
README-only evidence update.

## V16b.3b.5c — amortized unique-value reclamation (candidate)

Parent 510105ea212375ce8a6fb8c6d567ec724e3ae008 preserves the
qualified shared-transport executable 9aafe3ea. The opted-in
decoded-value domain now uses BytePool::new_unique: separate
rotating VecDeque of weak owners, no content hashing or hash
buckets for these allocations. On each reservation inspect at
most eight records, reclaim only those with zero strong owners,
rotate live records to the tail. Reclamation runs before
pressure, so dead records need not accumulate to the capacity
ceiling. When still insufficient, retain the previous complete
reclamation opportunity (one full pass over the current deque)
before refusal; never introduce an artificial refusal merely
because eight visits were insufficient. Normal work is bounded,
pressure fallback is NOT constant-time; its visits are bounded
by tracked charged records. No change to local exhaustion/
fail-stop policy or semantic limits. Body/content-deduplicating
ingress/peer/history pools unchanged. Snapshot prefix includes
both storage types. Opt-in counters report visits, reclaimed
bytes, pressure-pass count/duration and record count, cumulative,
not exclusive CPU or an exact allocation high-water. Timing only
on pressure. Sampled snapshots may be busy/incomplete.

Tests cover independent equal values, last-owner transfer,
10,000 short-lived allocations alongside 64 live owners,
and a pressure fallback reclaiming a tail record beyond the
normal quantum. Existing body retention tests unchanged.
Tradeoff: eight strong-count checks per value reservation
and retained deque capacity; avoids hash work and expected
large lazy sweeps in steady-state churn, but live-heavy workload
can pay unnecessary visits and worst-case pressure scan remains.
Metadata capacity/allocator slack not proved; fixed accounting
allowance remains conservative, not an RSS bound. No proof or
trust changes. Exact CI required; compare pool-on trials with
the prior implementation under matched successful load.

## V16b.4d.1 — separate ordered installation from completion/encoding (candidate)

Private fixture only, optional RABIA_CANONICAL_TEST_ENCODER_SLOTS
(default zero = inline completion, positive bounded queue size).
Refactor the actual canonical origin installer to return an
opaque PendingOriginResults with the full installed result array,
reserved positions and decoded command. The array precedes both
credit owners in field drop order. No independent result escape
or new state transition. Completion still validates every exact
position, reported capacity and frame; the inline adapter calls
the same encoder. Replay has no result group. Charge the new
group owner conservatively per position; reserve exact encoded
frame array in completion. Full result materialization remains.

Ingress obtains the actual bounded mpsc OwnedPermit before
admission/order, in addition to existing operation/byte/body/
reply credits. Registration carries that unique queue slot to
the application owner. Apply sends installed work synchronously
using the reserved slot (no capacity wait, no new allocation
reservation after order); the dedicated supervised encoder
thread completes it and hands the credited group to the original
oneshot. Cancellation does not skip application or validation.
The queue is FIFO with one encoder and one ordered owner; per
connection still one outstanding group. Queue capacity counts
pre-order reservations plus queued items, not in-flight encoding.
Local exhaustion before order is Busy, not replicated error.
Unexpected ordered or encoding faults remain fail-stop.
Log actual reply deadline vs sender closure to distinguish the
previous EOF hypothesis. Sampled encoder queue age complements
existing stages. No consensus, transport, recovery or policy change.

Potential benefit: overlap origin completion/encoding with
execution of subsequent local/nonlocal slots. Cost: one thread,
handoff/cache movement, queue residence and possibly longer
retained old-value lifetime, extra group accounting, pre-order
slot pressure. Inline path also uses the refactored owner and
may have slightly different overhead; keep 9aafe3ea baseline.
No safe coalescing/splitting, incremental verified result
consumption, general capacity theorem or production activation
yet. Local 3-replica correctness and native-load CI exercise
encoder slots and value pool; other smoke cases retain inline.
Controller --encoder-slots selects matched private trials.
Exact CI and explicit lifetime/saturation tests required.

### Additional ownership/pressure controls

Tests exercise actual canonical ingress with a one-slot encoder
channel: a second group is refused before router registration,
operation and byte credits are unchanged by refusal, and
destruction of the first admitted group restores both credit
domains and the reserved channel slot. A separate ordered
application test defers a heap-backed exact Range, installs a
subsequent Delete, confirms old value backing and reply credit
remain pinned, and checks delayed encoding against the original
exact frame in a fixed test buffer. After encoding the backing
value is reclaimable even while encoded reply credit remains
held. No new trusted assumption or proof claim.

Verification evidence so far: 940680debb69e42e759933240a6c0ae9e6121db2
and b665fc043bc03230cc154abec6e5278dcd545a90 each passed 144 Rust
library tests (zero failures, three ignored) in debug and release,
strict Clippy, TCP regression and etcd oracle. Their quality
workflows 50137385354 / 50137752269 failed rustfmt only; apply
exact reported formatting changes. The latter completed the
positive application verification and entered the negative-control
gate (50137752168). Also copy sweep diagnostic counters and drop
the mutex guard before logging; avoids holding the pool lock
across stderr I/O. Added targeted tests in 0f7199f5; final
exact-revision qualification still required. No solver/resource
threshold, proof source or trust changes.

### V16b.4d.1 — exact CI formatting repair

The physical-resources checkpoint 625a8296b0bd65eb9997dd165767fd741b62213f
completed formal CI (50138410561): SMT, Coq, Verus, source closure,
186 positive executable application verification items with zero
errors, and all 126 negative controls rejected with proof errors.
Rust quality CI (50138410660) passed 146 library tests in each of
debug and release (zero failed, three ignored), 94 Python harness
tests, TCP process smoke, strict Clippy and the pinned etcd oracle.
Its sole failing step was cargo fmt --all -- --check, exit 1:
src/runtime/v16_canonical.rs:604, the Ingress::new invocation in
encoder_slot_saturation_refuses_before_registration_and_restores_credits.
Pinned Rust 1.99.1 and Verus 0.2026.10.18.7d82994 unchanged.

Repair fc19183d34752d6d6da29b070d3284dbea309c47 on
dev/v16b-encoder-ci-repair applies exactly that rustfmt diff (line
wrapping and trailing comma). No executable behavior, tests,
proofs, trust boundaries, source locks, policies, or thresholds
changed. The previous branch and 9aafe3ea performance reference
remain intact. Parent evidence is not exact-repair CI evidence;
rerun all normal gates on this branch and inspect raw results
before accepting it. No new benchmark or physical-bound claim.
After qualification, retain the matched inline/dedicated encoder
experiment and the transport/recovery diagnosis above. Production
activation, complete capacity enforcement and runtime refinement
remain open.

## V16b.4d.2 — retire decoded origin operands before completion (candidate)

Base 1edacd32d96080d87143e3e98535afd7e84c6cc5 on
dev/v16b-encoder-ci-repair. The code increment is
7f177cfb38ff11fc519b106e8ee07c9fd9226d5d; src/v16_policy.rs Git
blob 8e89a38d7ce7ead428c533d7006acf5216221142 (Git object ID,
not SHA-256). The parent formatting repair's Rust quality run
50140991840 passed. Exact candidate runs: Rust 50142949202 and
formal 50142949307; consult their raw results before qualification.
Pinned Rust 1.99.1, Verus 0.2026.10.18.7d82994, source locks and
all proof/mutation sources unchanged. No additional trusted
contract or policy change.

### Ownership invariant and rationale

The prior PendingOriginResults owner retained the full
BudgetedCommand until completion/encoding, even though the
verified CanonicalOrder::install_full returns an owned Installed
value (no borrow into the decoded command). Its Applied values
own all response and change images; heap-backed keys/values use
independent shared ownership. Retaining decoded operands across
the asynchronous queue is not necessary for result correctness.
In particular, a deterministic rejected Put can retain an
otherwise dead decoded backing allocation solely because its
encoder has not run yet.

Scope normalized borrowed operations to the installation call.
After it returns, destroy the decoded command before constructing
PendingOriginResults. Remove the decoded owner field and the
corresponding encoder-side destruction. The position iterator
still owns an independent group credit, and the result Vec
precedes it in struct field drop order. During completion the
position iterator and OriginReplies independently pin the same
group credit, including errors and partially consumed iteration.
Encoded frames retain the credit until writer completion or
cancellation. No reacquisition, post-order capacity wait, early
reply-credit release, application re-execution or result cloning.
Full byte identity and position/count checks remain; deterministic
application errors and fail-stop boundary errors are unchanged.

The authoritative KV state and installed response/change images
retain their own SharedPayload references. The unique backing
pool still reclaims a record only after the last strong owner
disappears, and only when a collection visits that record.
Earlier retirement therefore enables reclamation, but does not
guarantee immediate accounting reduction. Consensus/history
owners may still retain the immutable encoded body; this change
does not retire consensus history.

### Tests and verification

Add deferred_rejected_put_retires_decoded_backing_before_completion:
configure change_bytes=0 and a unique value pool sized for one
32-byte allocation plus BODY_OVERHEAD. Admit a valid Put; a
second backing reservation must fail while its decoded owner is
live. Install it in slot zero; require ChangeLimit, revision one,
and cursor one. Before encoding, a full-size reservation must
succeed after collection while the original reply charge remains
held. Compare the actual encoded result to the expected error
frame; only destruction of the encoded reply releases the credit.
The pre-change implementation would keep the pool pinned through
this check. Existing deferred Range followed by Delete and
installed-value lifetime tests cover the complementary live-owner
case. Existing cancellation/short-write controls remain intact.
The new regression is an executable ownership control, not a
Verus theorem or a new formal mutation. Verified application
source and its field-bound contracts are untouched; the runtime
lifetime composition remains an open formal obligation.

### Tradeoffs and measurement

One fewer decoded-command owner and descriptor allocation
retained per pending origin group, not one fewer allocation
created. Rejected or independently copied/inline values can
become reclaimable sooner. Successful heap-backed Puts often
remain pinned by state or change images, so do not claim that
all decoded value bytes are saved. Earlier release removes
unnecessary input pins from a slow encoder queue; some destructor
and allocator work moves from the encoder to the ordered
application thread. The inline path also uses the new lifetime.
PositionCharge already includes size_of PendingOriginResults:
its smaller layout can reduce that conservative per-position
component automatically, while decoded-input and other scratch
allowances remain. No deliberate reduction of logical output
bounds or separate backing budget. No RSS or worst-case
allocation theorem.

Measure matched 8B and 256B inline/dedicated cases against the
parent: throughput, p99/p99.9, per-thread CPU, encoder queue age,
value-pool live/expired charge, sweep counts and pressure time.
A workload with deterministic rejected Puts is a targeted
retention stress case, not a substitute for the normal successful
mixed workload. No measured improvement yet. Preserve 9aafe3ea
as the established earlier performance reference.

This is a narrow resource-lifetime increment, not completion of
V16b.3 or V16b.4. Remaining: broad Range/DeleteRange construction
and workspace bounds, incremental result consumption, complete
key/index/history accounting, group split/coalesce correspondence,
communication-plane diagnosis/isolation, reference-only consensus
design review, and canonical distributed qualification. Canonical
production activation remains disabled. Future Txn/MVCC/watch
work must continue to retain actual output/change/history owners
explicitly rather than retaining unrelated input commands.

## V16b.4d.3 — bounded decoder scratch (candidate)

Base 279a5e46122a34b328fd6d1099a864f8bb7de1db, whose executable
7f177cfb38ff11fc519b106e8ee07c9fd9226d5d passed Rust quality
50142949202 and formal CI 50142949307. Documented base formal CI
50143351403 also passed. New branch dev/v16b-decoder-scratch.

The canonical decoder formerly allocated an exact Vec of raw parsed
Fields<Range<usize>>, then a second exact Vec of retained fields.
The parser already validates the advertised count against MAX_BATCH
(128). Use a fixed local array of Option<Fields<Range<usize>>> for
the first pass; read_commands visits each parsed position once and
checks complete body consumption. No retained field or value backing
is allocated until that pass succeeds. Visit exactly the validated
prefix, preserving original order, and allocate only the retained
descriptor Vec and independent Put backing. No unsafe initialization,
new parser, changed wire format, semantic limit, or proof assumption.
The raw scratch array does not survive the synchronous decode call.
Keep the prior conservative per-position accounting allowance;
fixed stack storage is not a proof of aggregate thread-stack or RSS
bounds.

Tests add a valid Put prefix with trailing garbage, with the next
exact allocation deliberately disabled: rejection must be Trailing,
the backing pool must be untouched, and the next valid decode must
still encounter the injected allocation failure. A full 128-position
count-only Range batch succeeds with one retained descriptor
allocation; the second allocation control remains armed. Existing
admission fault injection now covers all three remaining allocations
(position array, retained layout and Put value) instead of four.
The original decoder would fail the new full-batch allocation and
malformed-input controls. Existing exact body equality, value
lifetime and structural validation tests remain.

Tradeoff: one fewer heap allocation/deallocation per decoded
batch and no raw-descriptor heap footprint; fixed stack scratch
is initialized on each call, including small batches. Stack size,
cache behavior and copying of descriptors may offset the gain,
particularly for group=1. Measure group=1/16/64/128, mixed and
count-only operations, 8B and 256B values, with inline/dedicated
encoding. Report CPU/op and tail latency separately for origin
and non-origin decoding. No measured speedup or RSS claim yet.

Intermediate 3e0179810f03639a14d0560622937d47f65dcc08 failed
the old four-allocation test and rustfmt (50146242780); both new
decoder tests passed in debug and release. e89e869505b4cb514679ba8e6b4bd3909de4fe0c
retargets the allocation injection (50146302286 / 50146306012).
Apply exact pinned rustfmt corrections from 50146242780, with no
semantic change. Exact final revision CI is required; proof,
source-lock, toolchain and mutation sources unchanged.

## V16b.3b — reservation-owned canonical input buffers (candidate)

Base d76a6d5695a9100113f51609a7471404169d1751, bounded decoder scratch; branch
dev/v16b-reserved-buffers. Changes src/byte_pool.rs and
src/runtime/v16_canonical.rs. No consensus, application, codec
format, proof source, mutation, or toolchain change.

Reserve the complete requested byte capacity plus the existing
ownership allowance before allocating. Reservation::allocate
uses fallible try_reserve_exact and checks the reported capacity
before any bytes are initialized. ReservedBuffer binds the
mutable Vec to its reservation, declaring bytes before credit:
cancellation or failed reads destroy storage before returning
the reservation. The canonical socket reader uses the wrapper
from pre-admission through publication; allocation refusal takes
the existing drain-and-overload path rather than attempting an
unaccounted allocation or entering consensus. Exact peer-body
copies now use the same bounded allocation request and pushes
within the checked capacity, eliminating the to_vec/boxed-slice
shrink path. The fast existing-owner lookup remains.

Fix a dedup publication race's accounting order: if another
thread published matching bytes after reservation, pin that
existing owner, release the mutex, destroy the redundant
allocation, and only then let Reservation::drop return its
charge. The duplicate path requires one additional mutex
acquisition (only the raced publication case), but avoids
allocator work under the pool lock. Invalid publication drops
the supplied bytes before returning its reservation as well.

Tests cover cancellation, exact capacity and initialized bytes,
publication and last-owner retention, an unrepresentable Vec
capacity request with full credit rollback, and duplicate
publication retaining only the original backing charge. Existing
dedup and rotating unique-pool tests remain.

Tradeoffs: one fallible allocation and capacity check per new
body, no shrink allocation, and explicit bounded initialization
may compile differently from bulk copies; benchmark CPU/op,
allocation rate, lock contention and pressure under real
canonical 8B/256B/1KiB/4KiB traffic. Shared peer copy affects
legacy modes too; preserve and measure historical point
regression. No change to legacy client split/merge allocation
paths in this increment. The guard bounds requested capacity
and refuses unexpected reported capacity before use; it cannot
bound allocator-internal overhead, transient allocator slack,
RSS, BTreeMap nodes, or Arc destruction internals. Weak-owner
sweeping is still a modeled charge with lazy reclamation, not
a proof that concurrent last-owner destruction has completed.
The application Vec capacity contract and key/index/history
allocation enforcement remain open. No new trusted assumption
or claimed formal heap theorem. Exact Rust and proof CI required.

## V16b.3c.1 — verified non-origin Range descriptor workspace (candidate)

Base e7c995e36c04dcebf9a18f7cd5f9d32e549a57e2, branch dev/v16b-range-workspace.
The normal Range executor now delegates to the same verified
range_reusing_entries routine with empty storage. Non-origin broad,
non-count-only Range can take an empty descriptor Vec from its
private DiscardScratch, execute exactly the full application
semantics, and recycle the result descriptor allocation after
clearing every Entry. Count-only and exact-key queries leave the
broad workspace alone. The returned requested capacity is checked
against the next operation's shape; discard the old allocation if
that shape is smaller. Errors may discard scratch and recreate it
lazily. No result or input backing survives in this scratch.

Preserve range_success/range_error, batch_steps, ordered cursor,
replay and field-bound contracts. Strengthen the scratch invariant
to prove empty entries and retained requested capacity bounded by
response_bytes / 24 at every operation and ordered slot. Add a
formal negative control removing the Range clear, while preserving
all existing controls. Add an executable control for repeated broad
queries reusing the same descriptor address, count-only queries
preserving it, a smaller limit shrinking requested storage, and
deletion proving no old heap-value owner is pinned by scratch.
No new trust, external body, semantic limit or error priority.

The capacity here is a verified logical allocation request, not a
formal upper bound on Vec allocator slack. One retained array per
canonical non-origin owner can reduce repeated broad query
descriptor allocation and copy work, but retains its high-water
allocation until a smaller broad query, error or owner destruction.
Full origin output ownership is unchanged; DeleteRange staging
reuse and incremental origin consumption remain open. Measure
repeated broad Range, alternating limits, count-only and mixed
point/Range workloads under matched policy and key population.
No performance claim until measured. Require exact Rust and Verus
CI, including all old controls and the new mutation.

Initial workspace candidate 69ee77c5852bbeb14cde870e93d26bf44f0a07f1: Rust debug and release tests
passed; formal run 50147958358 failed the application proof gate.
Downloaded artifact 17160640515 and inspected trust.jsonl: the
only unexpected diagnostic was CanonicalOrder::new's valid()
postcondition. OrderedApplication::new returned an initial model
but did not expose the preserved policy in its contract. Strengthen
that constructor postcondition to state its actual policy equals
its input limits, already ensured by Application::new. No executable
change, no weakened invariant, and no trust allowlist change.
Requalify this exact repair, including all mutation controls.

Second candidate c4860f2e8d616a9e3593edcc5bd7f4c04387dd04 (formal run
50148341284) rejected the public constructor contract's direct access
to an opaque private field. Expose policy preservation through a
closed specification accessor, and explicitly establish the equality
inside CanonicalOrder::new. The contract still preserves the exact
policy, and no executable path or trust boundary changes.

### V16b.3c.2 — non-origin DeleteRange output workspace (candidate)

Keep a separate owner-local DeleteScratch for empty change and previous-image
descriptor vectors. Recycle only after successful broad DeleteRange; exact
deletes and Put/Range do not consume it. Reuse only when the next preflight
returns the same deletion count and previous-image projection, otherwise
replace with the original count-sized requests. Error paths retire the taken
scratch; empty broad deletes replace it with zero-capacity requests. The
verified invariant records empty vectors and the prior deletion count bounded
by scan/delete policy. Clear both vectors before retaining; two additional
mutation controls independently remove those clears.

The original scan/staging, policy checks, revision handling, ordered removals,
change images and result contract remain unchanged. This does not recycle
the preflight match vector, nor establish a physical allocator capacity
bound. Retaining empty output descriptors trades owner-local memory between
deletes for fewer allocation/free pairs in repeated same-shape workloads;
variable deletion counts may yield little benefit. No extra payload copies.
Add a real ordered non-origin test for repeated two-key deletion, stable
output descriptor addresses, empty scratch and replacement after empty delete.
Require exact Rust and formal CI including the new and prior mutation controls.

Range checkpoint 904d3008cce6204b2f51c4188fb2e8f1b6638734 passed
Rust debug/release tests and the executable application proof gate;
Rust quality run 50148865055 rejected two test formatting lines and
two style lints in the verified discard routine. Apply the exact
rustfmt edits and narrowly permit only manual_unwrap_or_default and
collapsible_if on that routine to retain explicit proof-bearing
branches/constructors. No verification bypass or behavior change.
Re-run exact-revision qualification.

The source auditor rejected the proposed lint allowance (Range run
50149714545). Keep the audit whitelist unchanged: initialize explicit
empty storage then replace it on Some, and use a single tuple pattern
for output recycling. Update mutation anchors only to match the new
indentation; all intentional faults remain the same. No lint
suppression remains. Re-run the full executable and mutation gates.

## V16b.4 — integrated pipeline candidate (2026-12-17)

Branch `dev/v16b-integrated-pipeline` builds from a051ad338aed21a0f48b56b17e702c333c0c0af5.
The exact upstream DeleteRange output checkpoint passed Rust 50150038253
and formal 50150038247; the Range checkpoint passed 50150008640 and
50150008399. Merge the separately qualified owning cursor 3b00aa56249788fc5df30b3a2aff1e8b2f50bbce
(Rust 50152386535, formal 50152386435), raw-byte repack planner
6ee752c9c8fdefb99456e76b8eb92b670e99b3f2 (50152263634, 50152263424)
and seeded TCP fixture e3caf6bcaa23d55d1a6db0883d8876634e6eb83c
(50149028035, 50149027827). Preserve both sets of executable proof mutations.
These are *individual* qualifications, not evidence about the combined tree.

### Inline incremental consumption

`src/v16_policy.rs` checks the exact decided body, policy, batch identity and
position count, reserves the encoded group descriptor array, and then takes
exclusive ownership of the existing CanonicalOrder. It starts the proven
cursor and pairs each yielded original offset with its independently reserved
position. Each result is encoded and dropped before the next application step.
No client frame is published until finish returns the complete owner. Replay
and rejection restore the owner without emitting replies. Unexpected post-decision
completion failure leaves no resumable owner and the public boundary exits 70.
`src/runtime/v16_canonical.rs` invokes this route in the real private TCP fixture
when no dedicated encoder permit was reserved; the dedicated encoder retains
the full-result path so apply/encode overlap and existing queue accounting
remain independently measurable. Add a mixed-operation comparison of exact
encoded frames, revision, cursor and credit release against the deferred route.
The seeded distributed fixture is carried forward in Rust CI.

The Verus cursor establishes ordered application steps, completed prefix and
replay/slot progression. The surrounding Rust encoding/credit/recipient adapter
is tested, not yet formally refined end to end. Inline memory consumption of
logical outputs should fall from a batch to a single operation, excluding
encoded frames, decoded operands, state and retained history. No admission
credit reduction is justified by this change. Encoding is now interleaved with
apply, increasing coupling and potentially reducing locality; compare both
modes on matched workload. Inline stage telemetry records combined
apply_encode_ns under rabia_canonical_incremental (do not compare it directly
with the previous separate apply_ns and encode_ns). No physical measurement.

The repack planner is present but not yet wired to publication. Delete staging
reuse and communication plane isolation are separate subsequent gates. The
production backend, consensus protocol, durability and etcd API surface are
unchanged. Exact-tree Rust and formal qualification is required before promotion.

### DeleteRange preflight staging reuse (candidate)

Extend DiscardScratch with a separately retained empty match-image Vec and
its logical requested capacity (bounded by scan_entries, delete_entries and
change_bytes / 24). The existing preflight accepts empty storage and grows
through the already verified bounded_entry_push; it still checks every
limit before removing any key. Oversized requests are discarded. A broad
non-origin success clears all staged images and retains only the allocation;
empty deletes and error paths drop it. Exact deletes and origins pass no
persistent stage and retain the old move-out path. The non-origin route
shares each entry into its change image while retaining the staging allocation;
verify logical image equivalence and charge equality rather than Arc identity.
This adds one key/value share and corresponding drop per deleted key. It may
lose on isolated deletes or large refcount-heavy workloads; compare repeated
same-shape/variable-shape broad deletes, prev_kv on/off and error paths with
CPU/op, allocations and tail latency. No extra payload copies or policy changes.
Tests check all three descriptor addresses, empty storage and final weak-owner
release. The new formal negative control removes the staging clear. Logical
requested capacities are not physical allocator guarantees. No trust change.

Rust runs 50193374534 and 50193819334 passed debug/release, TCP smoke,
Clippy and the pinned etcd differential oracle but rejected only the policy
adapter's formatting. Apply the exact reported rustfmt diff; no executable
semantic change. The staging executable proof step also passed in run
50193819327, with negative mutations still in progress at this checkpoint.
Requalify the exact tree.

### Opt-in canonical repacking on the actual router (candidate)

`RABIA_CANONICAL_TEST_REPACK_OPS=1..128` enables an inline-only private
fixture; zero (default) retains original routing. Optional
`RABIA_CANONICAL_TEST_REPACK_BYTES` bounds each chunk at or below the
negotiated body limit. Dedicated encoding with repacking is rejected at startup.
The router drains only presently queued groups into a window of at most
MAX_BATCH operations, preserving arrival order and carrying at most one
nonfitting original group. No timer is added. The qualified raw-byte planner
validates and splits/coalesces, and the adapter checks every (group, offset)
against original admission counts. Before publishing any fragment it reserves
all new bodies from the existing retained pool, all chunk reply/decode charges
from the existing reply/value budgets, and all original reply arrays under the
original group credits. An unchanged single group avoids copying; any failed
preparation drops the candidate allocations and submits the intact originals.
Stricter chunk targets are optimization targets, not new semantic limits.

Each new chunk receives a distinct BatchId, revalidation and registration
before publish. The router waits for its actual ordered completion before
publishing the next chunk, even across lanes; no partially published planning
fallback or later piece overtaking. Exact result counts are checked and encoded
frames transferred without copying to original group/offset destinations.
Chunk frames retain their own credits and original arrays their original
credits. Original operation and body admission credits and original decoded
owners survive through all ordered chunks. No client frame is sent before the
whole window completes, including disconnects. This does not promise atomic
transactions or exactly-once retries after a lost connection. Unexpected
post-publication errors are process-terminal under existing supervision.

Changes src/runtime/v16_canonical.rs, src/runtime.rs, src/v16_policy.rs,
src/v16_reply_budget.rs and checks/canonical_tcp_smoke.py. Add prepublication
split/merge and refusal/credit rollback unit controls, an actual 3-replica,
4-lane seeded model test with cap 2, and first-window evidence plus counters
canonical_repack_windows/chunks. The test demands the live repack path is reached.
No new consensus message, trusted proof assumption, or production activation.
The raw planner and cursor's executable proof remain separate from the tested
router mapping; a formal adapter/refinement theorem remains a future gate.

This conservative integration prioritizes ordering and credit safety over
throughput. Serial completion adds a latency round trip per fragment and stalls
unrelated local admissions behind a window; conservative double reservation of
decoded bodies/value/reply credit can reduce admission and trigger fallback.
Coalescing may amortize header, consensus and per-batch overhead at high ingress
rates. Splitting can reduce individual frame size but may worsen tail latency.
Measure actual coalescing ratio, fallback reasons, queue age, per-op CPU and
latency with 1/4/16/64/128 operation caps and matched resource policies. Replace
the serial baseline only after a proved dependency/recipient composition design.
No measured throughput or etcd v3 API compatibility claim.

Rust 50194548253 passed both test profiles including the live split-model
fixture and etcd oracle, and Clippy; only rustfmt (three reported changes)
failed. Apply those exact edits. Also retarget the old delete-on-error
negative mutation to the new staging-return signature after formal run
50194426645 found no matching old anchor. All 56 application anchors checked
unique; require the full mutation suite, not merely source-anchor matching.

### Experimental communication-plane isolation (candidate)

Set `RABIA_PEER_PLANES=1` on every replica (default zero retains the original
single connection). The existing handshake now negotiates that bit and, only
in isolated mode, one validated plane byte after the existing identity and
policy descriptor. Mixed modes and invalid classes fail closed. Identity
checks remain static configuration/IP checks on a trusted experimental LAN,
not cryptographic authentication. There is no change to the agreement engine,
command-carrying consensus, peer body codec, global decision order, recovery
algorithm or the default application backend.

| Plane | Existing messages |
|---|---|
| Control | All Consensus variants (still value-carrying), BatchAck, BatchReady, BatchFetch, live broadcast Decision |
| Data | Request (ordinary propagation and fetched bodies) |
| Recovery | CatchUp and directed Decision responses (including catch-up pages) |

A received Decision is valid on either Control or Recovery because its
existing frame does not encode broadcast/direct provenance. Other messages
are exhaustively classified; receiving on the wrong plane closes that
connection before lane delivery. Each destination has independent queue,
writer task, TCP connection, retry loop and credit on each plane, so a stuck
bulk write cannot occupy the control writer or its reserved queue bytes.
The existing RABIA_PEER_QUEUE_BYTES ceiling and RABIA_QUEUE_CAPACITY are
partitioned by thirds, with any remainder assigned to Control. Enabling the
mode requires room for at least one largest frame and one slot per plane;
no 3x multiplication of the outbound framed-byte limit. Writer batch sizes
are partitioned as well (minimum one per plane). Queue and in-flight credits
are returned only when frames are retired. Independent active-reader permits
prevent data/recovery readers occupying the control reader allowance, while
a shared bounded handshake pool limits pre-identity work. Reader scratch,
socket buffers and connection metadata are a separate cost: at most
3*(2*N+8) active admitted readers plus 2*N+8 handshakes, with each active
reader retaining a 32KiB BufReader and at most one frame scratch allocation
plus normal retained-body accounting. In single-plane mode the old active
connection limit applies. These are requested/structural limits, not an RSS
or kernel-buffer theorem. Plane byte quota applies to queue+writer bytes,
not dispatch's transient encode allocation or the shared retained-body pool.

Preserve aggregate queue telemetry and add per-plane/per-peer count and byte
refusals, live and peak charged bytes/messages, and aggregate successful
frames/bytes, connect/write retry counts, service duration (dequeue to complete
write, including retry), and sampled queue age (enable RABIA_PROFILE=1).
A successful TCP write is not proof of remote application. Counters are
observational, not synchronization. Class checks and queue-reservation tests
cover mixed-mode handshake, all plane IDs, wrong-plane rejection before lane
delivery, simultaneous stalled bulk queues, control capacity and credit
release. Real TCP fixture tests cover the isolated split-model path and a
3-node majority run after one process stops. The independent order/application
proofs remain required; network scheduling and codec correspondence are not
formally proved by these tests.

Tradeoffs: a blocked recovery writer no longer head-of-line blocks live
consensus on its TCP connection; separate queues also protect control credit.
TCP flow control, retransmission and batch round trips become class-local,
but cross-plane reordering is intentional. No global FIFO across classes is
assumed. Consensus itself still sends bodies, and lane ingress, dispatcher,
worker CPU, NIC, allocator, and retained body pool remain shared. Fixed thirds
may strand credits when one plane is idle; two additional connections per
peer direction increase sockets, handshake/reader buffers, and scheduling.
Extra observational atomics and optional timestamps cost CPU. The default
single-plane route retains logical policy but carries a small additional
queue metadata field; benchmark its regression too. Separate task scheduling
avoids absolute-priority starvation, but liveness is not proved and fairness
still depends on scheduling/network progress. No physical speedup claimed.

Run `python3 checks/canonical_tcp_smoke.py --replicas 3 --lanes 4 --peer-planes --repack-ops 2 --model-rounds 24`
and `python3 checks/canonical_tcp_smoke.py --replicas 3 --lanes 4 --peer-planes --crash-one --encoder-slots 8 --skip-pressure`.
For physical CloudLab qualification, use exclusive allocated hosts and pinned
worktrees. Begin with short (e.g. 5s) bounded experiments; do not launch a long
saturation test until finite retained-history budgets and exhaustion behavior
are established. Compare matched single-plane/isolated queue-byte ceilings,
steady state and injected slow receiver/recovery, healthy and failed-peer
scenarios, control queue age/tail latency, recovery completion time, goodput,
CPU/op, allocation rate and per-plane credit pressure. Current private fixture
is not a production etcd v3 API server: lease/watch/Txn/MVCC historical reads,
compaction, crash recovery/durability and authenticated membership remain open.

Initial isolation checkpoint c98f90822361c340dfe0697945c2a82037744b1a:
Rust run 50195453651 passed both debug and release (165 library tests each),
Clippy, the TCP suite and exact etcd oracle, but rejected formatting on the
new transport/test code. Its isolated split-model case confirmed 111 frames
across 27 groups, final revision 59 and four keys, and the isolated one-crash
case confirmed 153 frames across 11 groups with final revision 138; both
profiles passed. Apply only the exact reported rustfmt changes here. These
are finite semantic and fail-stop smoke checks, not a physical slowdown,
reconnect endurance or liveness proof. Re-run the exact revision's gates.

### Positional composition proof and directed cancellation qualification

Introduce an executable Verus PositionCursor in src/application_reply.rs. Its
constructor rejects zero-count sources; its step contract proves the current
(group, offset), exactly advances to the next offset or next group, and returns
None only at complete exhaustion. The existing no-cheating accounting gate
verifies this file directly. Add independent mutations aliasing a nonfirst
offset and falsely finishing before the first position. There is no unchecked
trust or new external body. Use the same cursor in src/runtime/v16_canonical.rs
for pre-publication planner positional validation and frame transfer; check the
actual destination length equals the proved next offset and require exhaustion
on both routes. This proves the executable positional progression, not a full
refinement of Tokio/codec/BytePool or distributed scheduling.

A deterministic router test preloads three two-operation groups and uses cap 3,
forcing two chunks spanning two lanes and a source-group boundary, not relying
on opportunistic OS coalescing. Cancel the middle client's receiver before any
publication. Drive actual registered origin installation with the ordered
owner and verify exact first/last wire frames against separate original-group
execution, final revision, no subsequent chunk before completion, no early
original reply, combined count, credit release and completion despite the
cancellation. This controlled router harness is complementary to the actual
multi-process TCP split/recovery fixtures (it does not simulate consensus).
The exact integrated qualification tree is subject to all prior formal
negative controls plus the two new controls and all Rust/etcd gates.

Rust run 50195991076 (format-only isolated transport checkpoint) passed all
quality gates. Qualification run 50196145971 passed debug and release (167
library tests each), including the deterministic coalescing/cancellation and
position cursor controls, Clippy, legacy and canonical TCP smoke, and pinned
etcd oracle; only formatting failed. The positive no-cheating accounting gate
and executable application gate passed in 50196146092, with mutation rejection
still running. Apply the exact rustfmt changes. Add a test that primes a
DeleteRange stage, triggers DeleteLimit on the next two-key preflight, proves
revision and both keys survived, confirms scratch retirement, then deletes the
keys and checks final weak-owner release and stage recreation. This is a new
executable regression control only, no proof or runtime semantic change.

Clarification: receive-side raw frame allocation and replacement can briefly
overlap old/new Vec backing in addition to BufReader, and allocator/kernel
slack is not accounted by the framed-byte ceiling. Measure both requested
allocations and RSS, and maintain finite history bounds before extended runs.

Runtime run 50196608678 for 364afafd033d038a76ad447895d5b9ee05cc0944
passed the added deterministic deletion-failure test in debug/release (168
library tests in each), TCP smoke, Clippy, and the pinned etcd oracle. The sole
quality failure was one long let-else layout in that new test; apply the exact
rustfmt line break. No executable semantic or proof obligation changes.

**Accepted intermediate evidence:** repack checkpoint
e207046f416c429cbcd4f1a9efbf52d33c1f991b passed Rust 50195201132 and
formal 50195201069, with 191 verified application obligations, zero errors in
that gate, and all 132 intentional proof mutations rejected for proof errors,
including the stage clear, delete-on-error, cursor misposition and premature
completion controls. Isolated transport checkpoint
548186088b93d98b7b4f6ddab9a2da6a75920302 passed Rust 50195991076.
The final position-proof candidate includes 134 intentional controls; require
all 134 rejected and the exact final revision's full quality suite. Do not
confuse independently accepted checkpoints with final combined acceptance.
