# CloudLab distributed experiments

Adapted from the Python experiment workflow in [ltseng3/lock](https://github.com/ltseng3/lock/tree/997e477e03e92794a07ca85e1f7af9cb7caa1bc9/experiments). Rabia uses its existing TCP KV protocol, not RDMA verbs.

## Before starting

- Run from the Rabia checkout on node 4 (10.10.1.4 by default). The controller uses local subprocesses on node 4 and ordinary SSH/rsync/SCP to other listed nodes. Confirm the topology matches your reservation. The example addresses and SSH user are inherited from lock's topology; change them or pass --ssh-user as needed. Set --identity if your SSH agent/default key is not sufficient.
- All active nodes need Linux, Python 3.11+, rsync, coreutils (timeout), util-linux (taskset/lscpu), iproute2 and working network connectivity. The controller needs git, tar, OpenSSH and rsync. Replica nodes need Rustup with Rust 1.99.1 and the linker/build dependencies required by cargo. Install these prerequisites before running; no privileged provisioning or SSH-key changes are performed by this harness. In particular older Ubuntu images may need a newer Python installation.
- Use the private experiment network only. The Rabia peer handshake checks the configured peer source IP. The preflight checks local IPs, distinct boot IDs, physical core availability, idle ports, and selected source IP for each peer route. The supplied 10.10.1.x addresses were used by lock; if these refer to IPoIB, Rabia TCP runs over IPoIB rather than Ethernet. Edit tcp_ip to use the intended Ethernet interface. ssh_host and tcp_ip are independent.
- The controller requires a clean tracked working tree (untracked result files are fine). It deploys an exact git archive of HEAD into a new /tmp/rabia-* directory on every active node, then builds release server binaries on replicas in parallel. It does not delete existing remote directories, install packages, or restart a crashed replica inside a trial. A custom --remote-dir must not exist on any active node. Builds happen once per invocation.
- The default clock check uses three short SSH date samples per client and requires the tightest offset interval to be within 100 ms of the controller clock. Synchronize the experiment clocks (NTP/chrony) before running. Slow SSH or clock offsets can fail this check even when servers are healthy. --clock-tolerance-ms is configurable (recorded in the manifest as actual offset bounds); do not relax it silently for published measurements.

## Topologies and runs

| File | Replica node IDs | Client node IDs | Controller |
|---|---|---|---|
| apt8_three_matched.json (default) | 1,2,3 | 6,7,8 | 4 (controller only) |
| apt8_five.json | 1,2,3,4,5 | 6,7,8 | 4 (also replica) |
| apt8.json (original lock layout) | 1,2,3 | 4,5,6,7,8 | 4 (also client) |

From node 4:
 
    git switch dev/v6-indexed-io
    git pull --ff-only
    python3 experiments/run.py --dry-run --smoke
    python3 experiments/run.py --smoke
    python3 experiments/run.py --topology experiments/topologies/apt8_five.json --smoke

The smoke uses a real three-second mixed KV workload, four lanes, four requests per group/consensus batch, two logical clients per client host. Before each timed trial the controller sends a real ordered GET to each fresh replica and requires a None response. This exercises consensus and peer connectivity, not just listener readiness; the probe adds a few initial requests to the new history.

Quick sweep (six trials per topology, 96 total logical clients, batch sizes 4/8/16, lanes 8/32, one consensus worker, five-second measured interval):

    python3 experiments/run.py
    python3 experiments/run.py --topology experiments/topologies/apt8_five.json

Longer concurrency/batching sweep (32/96/192 total clients, batch sizes 4/8/16/32, 32 lanes, five repetitions):

    python3 experiments/run.py --suite experiments/suites/scaling.json
    python3 experiments/run.py --topology experiments/topologies/apt8_five.json --suite experiments/suites/scaling.json

Use --max-trials 1 for a first trial, --total-clients 32 to match the old total concurrency, --duration-seconds 5 and --warmup-seconds 2 for overrides. --repetitions overrides the suite. Copy/edit a suite JSON (an untracked /tmp file is fine) to change lanes, workers, CPU allocation, transport group, consensus batch, peer coalescing, key count, write percentage or time. The default fixes four physical cores per replica and one physical core per client host (one Python event loop); allocations are chosen from allowed physical core representatives. Four cores per replica still oversubscribe the V6 scheduling domains. Try more server cores separately, e.g. eight if available. Total logical clients are split evenly across client hosts; unique client IDs route round-robin across replicas. The harness checks the maximum possible in-flight requests per replica against the 4096 waiter bound. It skips incompatible worker/lane and consensus/transport batch combinations. No multi-process client workers per host yet.

## Lifecycle and metrics

Each case starts fresh processes and a new random cluster ID, with replica indices assigned in the JSON replica order (0..N-1). The controller first completes readiness GETs, waits for client READY markers, checks clock offsets and releases a common future wall-clock start. Clients translate that epoch to their own monotonic clocks, warm up, drain, then use a scheduled measurement interval. The drain gap defaults to two seconds; a client missing its measured start by over 100 ms fails the trial. This is bounded approximate synchronization, not a hardware-timestamped barrier. The elapsed measurement window is fixed and timed locally; only completed responses within that window count. Late responses drain separately. All transport-group requests carry their common send timestamp, matching the earlier client-side latency semantics.

Per-client-host latency histograms use 10-us bins. Pooled quantiles are computed from all client sample counts, and represent the upper edge of the quantile bin (within 10 us of the empirical sample). They are not averages of per-node percentiles. Sum of per-host completion rates approximates aggregate cluster throughput over the common interval. Per-host CPU seconds include final drain and are not exact measurement-only utilization. The controller validates RESULT identity, duration, nonzero completions and histogram accounting, and checks that replicas remain live through measurement. A malformed, conflicting, missing or timed-out response invalidates the trial. No client-side semantic linearizability oracle is run on the throughput workload; the existing TCP correctness checks remain separate.

Output: results/<run>/summary.csv (one row per attempted trial, flushed incrementally), source.json, topology.json, suite.json, inventory.json (CPU/interface/boot information), build logs and binary hashes. Each trial contains cluster.conf, manifest.json, client-results.json with raw histograms, node logs, and protocol-samples.csv if samples exist. The summary includes aggregate ops/s, pooled p50/p95/p99, per-host min/max throughput, late count, CPU/drain diagnostics, and R0 sampled slot/occupancy/fast-path counters where available. The queue drop count is the sum of last reported cumulative per-replica counters, not exact timed-window drops; protocol snapshots are cumulative and may include probes, warmup and drain. Do not sum replicated slot counts.

On error the controller records a failed trial, collects available logs and stops the sweep. Cleanup uses the unique trial path and recorded watchdog PID, never blanket process-name kills; every trial has a watchdog timeout even if the controller disconnects. Remote source and logs are retained for diagnosis. Do not start simultaneous runs on the same replica IP/port pair. A failure during deployment/preflight may leave an unused remote directory; choose a fresh path for the next attempt.

## Validation boundary

The controller unit tests, dry-run configurations and multi-client-process TCP driver smoke can run in CI without CloudLab. The smoke uses real local TCP replica processes, not distinct physical machines. SSH/rsync, multi-host IP routing, clock synchronization, physical NIC performance and end-to-end deployment on the actual reservation require a real CloudLab smoke. No production or proof claim follows from the benchmark. The Rust implementation and Verus proof sources remain unchanged.
