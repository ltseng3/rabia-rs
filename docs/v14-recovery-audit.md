# V14 recovery and experiment handoff

This branch contains experiment tooling only. Its parent is the newest observed
published development tip, dev/v9-decoded-batches
(3c8c1782fba292f8e3418316c98a5df992bd9892). It is NOT the V14 implementation.
Do not build or deploy the parent branch as V14.

## Source availability

GitHub returned "No commit found" for both exact commits in the supplied
rabia-batch128-verification ZIP's versions.log and bundle-check.log:

- V13: 83fa461c4e61251d2e27585c4a1911c8e0eed1e1
- V14: 3fc08840cde0209e7b790226c4a4a757ea328f4b

The uploaded ZIP has logs, source SHA-256 manifest and proof evidence but no
source checkout, patch, or Git bundle. Exact V14 cannot be reconstructed from
hashes. If either commit exists in a CloudLab checkout, publish it using Git
without force-pushing or replacing existing branches. If only V13 exists,
publish it and recover/reimplement the V14 changes separately.

## Audit of supplied logs (not independently rerun)

- Debug and release: 63 passed each, one ignored; separate ignored growth test passed.
- Python: 55 tests, final unittest result OK.
- SMT: 15/15 parametric and 11/11 history outcomes expected; before/after logs identical.
- Verus: weak_mvc 31, operational 51, value_carrying 63, ledger_entry 93,
  batch_apply_entry 36, rules 29, sender_row 7, kv 27 verified, zero errors.
  Mutation log reports 37 rejected mutations.
- Initial Rust test exposed InvalidCommand when standalone admit_group still
  rejected >64; commands-and-status.txt reports fixing it to use MAX_BATCH.
- TCP profile and recovery logs report 128-operation decisions from two groups
  of 64, with and without spreader; release smoke also passed. Paused replica
  executed all 129 operations after resuming.
- Layout: Command/Value/Vote 2560 -> 5120 bytes; Message 2576 -> 5136;
  PeerMessage 2584 -> 5144. Applies even to 64 configured operations.
- Original four-case dry run used 384 clients, 4 consensus workers,
  2 pipeline rounds, 500 us wait, fixed offered rate 1.3M.
- Archive reports unchanged spec, Cargo.lock and reference/sources.lock;
  independent source inspection, RB09 check, theorem review, global executable
  refinement, codec/client linearizability and CloudLab performance are not
  established by these logs.

## New CloudLab test plan

Use the exact V14 checkout on node4 and fetch this tooling branch. Run the script
via git show and PYTHONPATH=experiments python3 - --dry-run, then without
--dry-run. The script refuses other commits or tracked changes. It uses the
existing Sweep API and retains the user's 16 lanes, 8 consensus workers,
4 rounds, 4 peer workers, 4 client workers, idle proposals enabled, spreader
off, 250/350 clients and profile output. Compare consensus 64 vs 128, with
transport 64 in both and wait 15/500 us. Default two repetitions and 1.3M
offered operations/sec (16 trials); --rate 0 selects closed loop. The positional
rates argument sets the offered rate in the observed Sweep implementation.
The script first previews every trial and uses Sweep.publish for combined
results and the SCP command. This tooling has not been executed on V14 or
CloudLab; exact source must be recovered first. All replicas must run matching
binaries on a fresh cluster.
