# CloudLab distributed experiments

Adapted from the Python experiment workflow in [ltseng3/lock](https://github.com/ltseng3/lock/tree/997e477e03e92794a07ca85e1f7af9cb7caa1bc9/experiments). Rabia uses its existing TCP KV protocol, not RDMA verbs.

## Before starting

- Run from the Rabia checkout on **node4, apt030.apt.emulab.net**, by default. The controller uses local subprocesses on node4 and SSH to the other four public management hostnames. The default SSH user is tsengle. Set --controller-node to the actual node ID if running on another listed machine, and --identity if needed. Do not run from an unrelated machine with a local controller ID.
- Fresh Ubuntu 24.04 CloudLab reservation: the controller needs Python 3.11+, git and working SSH initially, and the hosts need their experiment addresses configured (iproute2). Run `python3 experiments/run.py --setup` once before smoke. This explicit opt-in installs missing Ubuntu/Debian system packages on the selected active hosts/controller via passwordless `sudo -n`, installs the repository-pinned Rust toolchain on selected replica hosts as the normal user under `$HOME/.cargo`, then runs preflight and exits. It does not upgrade the OS, change SSH keys/network settings, install Verus/Coq, deploy binaries or start experiments. Existing installed packages/toolchains are reused; Rust installation is serialized to avoid concurrent writes to shared home directories. `setup.json` and `setup-*-*.log` in the output directory record per-host success/failure. Rerun after fixing any failed host. For a custom reservation, specify `--topology` or edit the topology to match actual SSH hosts and private IPs first. `--setup --dry-run` prints the plan without SSH or installation. Ordinary experiment runs never invoke sudo. Older images need Python 3.11+ installed first.
- Rabia data traffic uses **TCP over the private experiment network**, not RDMA verbs. On the current reservation the user confirmed that 10.10.1.1–5 are assigned to Ethernet interfaces (enp3s0f0 on node0, enp5s0f0 on nodes1–4); the active InfiniBand mlx4_0/1 port is separate. The default topology files now use these explicit addresses. The controller validates that each address belongs to one UP interface, checks distinct addresses/boot IDs, and verifies source address and outgoing interface for each peer/client route. Preflight prints DATA NETWORK and records actual interface names/link types in inventory.json. Label these runs TCP/Ethernet, not IPoIB. For a separately configured IPoIB network, use a custom topology with explicit IPoIB addresses or tcp_ip set to auto (strict discovery on an UP InfiniBand link in 10.10.1.0/24). No automatic network reconfiguration. SSH and data addresses are independent.
- The controller requires a clean tracked working tree (untracked result files are fine). It deploys an exact git archive of HEAD into a new /tmp/rabia-* directory on every active node, then builds release server binaries on replicas in parallel. It does not delete existing remote directories, install packages, or restart a crashed replica inside a trial. A custom --remote-dir must not exist on any active node. Builds happen once per invocation.
- The default clock check uses five timestamp exchanges over an already-established SSH stream per remote client (local controller offset is zero). Connection setup/authentication/interpreter startup and teardown are excluded. The tightest conservative offset interval must be within 100 ms of the controller clock; no symmetric-delay assumption. It runs before deployment and again before releasing each trial. A failed timing prerequisite stops the sweep after safe cleanup and collects the attempted trials. Synchronize the experiment clocks (NTP/chrony) before running. Actual offset, high round-trip latency or a clock step during sampling can still fail this check. --clock-tolerance-ms is configurable (recorded in the manifest as actual offset bounds); do not relax it silently for published measurements.

## Current five-machine reservation

| CloudLab node | SSH host | Private data IP | Three-replica run | Five-replica run |
|---|---|---|---|---|
| node0 | apt036.apt.emulab.net | 10.10.1.1 | Replica 0 | Replica 0 |
| node1 | apt033.apt.emulab.net | 10.10.1.2 | Replica 1 | Replica 1 |
| node2 | apt031.apt.emulab.net | 10.10.1.3 | Replica 2 | Replica 2 |
| node3 | apt029.apt.emulab.net | 10.10.1.4 | Client | Replica 3 + client |
| node4 | apt030.apt.emulab.net | 10.10.1.5 | Controller + client | Controller + replica 4 + client |

Both configurations use the same two client hosts, the same total logical client count and the same client CPU assignment within a combined run. With five machines there is no dedicated client-only host in the five-replica case. Four physical cores per replica plus one disjoint physical core per client host is the default; in a combined sweep both roles' CPU sets are reserved on nodes 3 and 4 even for the three-replica phase. This avoids pinning a client on a server core but not shared NIC/memory resource contention. Target assignment is deterministic least-loaded among nonlocal replica destinations, so measured client requests cross machines even when their host also runs a replica. Actual assignments and maximum inflight per replica are recorded.

From node4:

    git fetch origin
    git switch dev/v7-sparse-recovery
    git pull --ff-only
    python3 experiments/run.py --dry-run --smoke
    python3 experiments/run.py --setup
    python3 experiments/run.py --smoke

Default --smoke runs one case with 3 replicas and one with 5. It uses a real three-second mixed KV workload, four lanes, four requests per group/consensus batch, two logical clients per client host. Before each trial the controller sends a real ordered GET to each fresh replica and requires a None response. This exercises consensus and peer connectivity; the probe adds initial requests to the history.

Quick sweep (six trials per replica count, 96 total logical clients, batch sizes 4/8/16, lanes 8/32, one consensus worker, five-second measured interval):

    python3 experiments/run.py

The default runs both replica counts sequentially (12 trials total), builds once per host and collects all five hosts' raw run trees after both sweeps complete. Select just one count with --replicas 3 or --replicas 5, or explicitly select both with --replicas 3 5. --max-trials limits trials **per replica count**. --total-clients 32 matches the previous total concurrency, but the load now spans two client machines.

Longer concurrency/batching sweep (32/96/192 total clients, batch sizes 4/8/16/32, 32 lanes, five repetitions, 60 trials per replica count):

    python3 experiments/run.py --suite experiments/suites/scaling.json

Use --max-trials 1 for a first trial per count, --duration-seconds 5 and --warmup-seconds 2 for overrides. --repetitions overrides the suite. Copy/edit a suite JSON (an untracked /tmp file is fine) to change lanes, workers, CPU allocation, transport group, consensus batch, peer coalescing, key count, write percentage or time. The default server allocation of four cores still oversubscribes V6 scheduling domains; try more server cores separately. One Python event loop per client host. The harness reports maximum possible in-flight requests using the actual remote target assignments. The server enforces its configurable operation and connection budgets. The harness skips cases where consensus workers exceed lanes.

### Compare consensus batches of 32 and 64

Use the `dev/v8-batch64` branch and run from node4. All replicas in a run need the RB06 build. The peer handshake rejects older RB05 builds, which can decode up to 32 operations per decision. The controller deploys the same commit to every replica.

```bash
git fetch origin
git switch dev/v8-batch64
git pull --ff-only
python3 experiments/run.py --replicas 3 --suite experiments/suites/batch64.json
```

The suite runs four five-second trials, one for each pairing of 32 and 64 consensus operations with 32 and 64 lanes. It uses four consensus workers, four server cores, 192 clients, and a 64-operation client group throughout. For each lane count, batch 32 splits each group into two consensus batches, and batch 64 puts the group into one. Compare throughput, p99, drain, and mean operations per nonempty slot (`sampled_r0_mean_batch` in the CSV) at the same lane count.

The 32-lane, batch-32 result is the control on the new build. Comparing it with an earlier V7 build also changes the in-memory command layout. The 64-lane cases double the number of slots in the merge window because the suite holds the window at two rounds. They measure that lane configuration as a separate factor. With three replicas, this suite has up to 4,096 operations in flight per replica. Use `--total-clients 96` for a lighter comparison or `--replicas 5` to run the same matrix on five replicas.

Legacy topology JSON files are available with `--topology`. The two current topology files also support explicit selection of a single replica count.

## Lifecycle and metrics

Each case starts fresh processes and a new random cluster ID, with replica indices assigned in the JSON replica order (0..N-1). The controller first completes readiness GETs, waits for client READY markers, checks clock offsets and releases a common future wall-clock start. Clients translate that epoch to their own monotonic clocks, warm up, drain, then use a scheduled measurement interval. The drain gap defaults to two seconds; a client missing its measured start by over 100 ms fails the trial. This is bounded approximate synchronization, not a hardware-timestamped barrier. The elapsed measurement window is fixed and timed locally; only completed responses within that window count. Late responses drain separately. All transport-group requests carry their common send timestamp, matching the earlier client-side latency semantics.

Per-client-host latency histograms use 10-us bins. Pooled quantiles are computed from all client sample counts, and represent the upper edge of the quantile bin (within 10 us of the empirical sample). They are not averages of per-node percentiles. Sum of per-host completion rates approximates aggregate cluster throughput over the common interval. Per-host CPU seconds include final drain and are not exact measurement-only utilization. The controller validates RESULT identity, duration, nonzero completions and histogram accounting, and checks that replicas remain live through measurement. A malformed, conflicting, missing or timed-out response invalidates the trial. No client-side semantic linearizability oracle is run on the throughput workload; the existing TCP correctness checks remain separate.

Output: results/<run>/summary.csv (one row per attempted trial, generated only after the sweep), source.json, topology-requested.json, topology.json (resolved addresses), suite.json, inventory.json (CPU/interface/boot information and role-specific core sets), build logs and binary hashes. Each trial contains cluster.conf, manifest.json, client-results.json with raw histograms, separate node-N-server.log/node-N-client.log, and protocol-samples.csv if samples exist. raw/node-N/<trial-id>/<role>/ retains all original remote configs, logs, PID and exit status files. The summary includes aggregate ops/s, pooled p50/p95/p99, per-host min/max throughput, late count, CPU/drain diagnostics, and R0 sampled slot/occupancy/fast-path counters where available. The queue drop count is the sum of last reported cumulative per-replica counters, not exact timed-window drops; protocol snapshots are cumulative and may include probes, warmup and drain. Do not sum replicated slot counts.

For every trial, the controller waits for each client watchdog's actual successful exit (not just a RESULT line), checks that replicas remain live, then stops and waits for server watchdogs. Server/client role paths are distinct on shared hosts. During the sweep it polls small status tokens over SSH, not full results. After every selected trial and replica count is finished or failed and safely stopped, the controller pulls the entire runs directory from each remote host once via rsync over SSH, copies its own locally, then validates and summarizes the results. Ordinary workload failures are recorded and the sweep continues after confirmed cleanup. If cleanup is uncertain or the controller is interrupted, the sweep stops without bulk collection; the remote files and controller manifests are retained for manual retrieval after watchdogs exit. Cleanup targets the unique trial path and recorded watchdog PID, never blanket process-name kills. Every trial has a watchdog timeout even if the controller disconnects. Remote source and logs are retained for diagnosis. Do not start simultaneous runs on the same replica IP/port pair. A failure during deployment/preflight may leave an unused remote directory; choose a fresh path for the next attempt.

## Validation boundary

The controller unit tests, dry-run configurations and multi-client-process TCP driver smoke can run in CI without CloudLab. The CI smoke uses three and five real local TCP replica processes, not distinct physical machines. SSH/rsync, multi-host IP routing, clock synchronization, physical NIC performance and end-to-end deployment on the actual reservation require a real CloudLab smoke. No production or proof claim follows from the benchmark.

## V7 recovery and reporting

The communication queue defaults to 65,536 entries (`--queue-capacity`, 1–262,144). Ingress waits for space. Each destination has an independent outbound queue which can drop messages when full. The server retains learned decisions up to the global log limit and keeps the existing pipeline window for active consensus and merging. Each lane requests up to 256 installed decisions from one rotating peer per processed maintenance tick.

### Reading the report

After the sweep, the controller prints two tables and saves them in `summary.txt`. Run numbers match data rows in `summary.csv`. The heading lists fixed settings. Group is the client transport group size and Batch is the maximum consensus batch size.

| Column | Meaning |
|---|---|
| ops/s | Successful responses within the timed interval across both client hosts, or all client hosts for a custom topology |
| p50, p95, p99 | Pooled client latency in ms, using all on-time responses |
| Drain, Late | Longest drain time in ms across clients and total responses after the deadline |
| Drops, Ingress waits | Cumulative outbound drops and waits for inbound queue space, summed across replicas |
| Catch-up reqs, Catch-up slots | Cumulative page requests and decisions offered in response, including retries. Delivery is unconfirmed |
| Buffered, Spread | Largest number of buffered future decisions on one replica and the difference between highest and lowest applied slot counts |

Replica counters include startup, warmup and drain. Samples are asynchronous, so a nonzero spread alone cannot establish that a replica fell behind. A dash or blank CSV field means unavailable. Cluster totals require a reading from every replica. Failed trials retain available diagnostics and omit performance figures. Check the trial manifest for the full error.

### Downloading results

The controller automatically creates `results/<run>.tar.gz` alongside the run directory, prints the archive size and SHA-256 digest, then prints an `scp` command. Run that last line in a **local terminal** in the directory where you want the file. It uses the configured SSH user and public controller hostname. Supply a local key with `scp -i` if needed. The controller's identity file stays on the controller. Compare the local `sha256sum` (or `shasum -a 256` on macOS) with the displayed digest.

The archive includes the report, CSV, manifests, raw logs, effective configuration and build metadata. With `--out`, the archive sits next to that directory. Existing archives are never replaced. A safely collected sweep with failed trials still produces an archive and exits nonzero. Setup, preflight, dry runs and uncertain cleanup produce no results archive. No bulk transfers occur during measurement.
