# V14 all-member experiment (not V15)

Owner requested two experimental knobs: Weak-MVC wait for all n senders
(including self) and a configurable recovery timer, tested at 1000 ms.
Defaults remain the original majority and 200 ms to preserve the control.

- `RABIA_WEAK_MVC_ALL=1`: proposal, STATE and VOTE rows freeze at n distinct
  senders; the resolution routines receive the same threshold. The existing
  batch-spreader majority is unchanged. The peer handshake rejects mixed modes.
- `RABIA_RECOVERY_INTERVAL_MS=1000`: positive integer milliseconds, 1..60000,
  controlling the existing periodic catch-up, consensus and batch retry tick.
  Connection retry delays and client timeouts remain unchanged.
- Both knobs are suite dimensions (`weak_mvc_all`, `recovery_interval_ms`)
  recorded in plans, summaries and manifests.

All-member mode is **fault-free experimental only**. One unavailable member
can prevent progress. Existing decision learning and recovery remain enabled:
waiting for all messages does not guarantee that every replica decides locally,
or that recovery traffic disappears. It also changes the proposal unanimity
condition, potentially increasing empty slots. Existing majority-threshold
protocol theorems do not establish the all-member variant; no new verification
claim is made. The verified rule and sender-row kernels, specs and locks are
unchanged.

Run `python3 experiments/v14_all_n_sweep.py --dry-run` to preview, or omit
`--dry-run` for a 2x2 comparison with two repetitions. `--all-only` selects the
requested all-n/1000ms treatment; `--workers 4 8 --batch 64 128` expands the test.
The existing runner prints CPU profiles, rates, recovery and latency and creates
the result archive; the wrapper additionally prints per-replica counters.

Validation status at creation: targeted Rust and Python tests added, but
Cargo, Verus and CloudLab runs have not been executed by the authoring agent.
