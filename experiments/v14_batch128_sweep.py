#!/usr/bin/env python3
"""Run paired 64/128 batch tests from the exact recovered V14 checkout.

From node4, at the V14 repository root:
  git show origin/dev/v14-batch128-experiment-tools:experiments/v14_batch128_sweep.py | PYTHONPATH=experiments python3 - --dry-run
Remove --dry-run to execute. No source files are copied into the V14 checkout.
"""
import argparse
import csv
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory, mkdtemp

V14 = "3fc08840cde0209e7b790226c4a4a757ea328f4b"


def require_v14():
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    if head != V14:
        raise SystemExit(f"Expected original V14 {V14}; found {head}. Refusing to benchmark a different implementation.")
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], check=True)


def print_slot_counts(arm_dir, log):
    print("\nReplica 0: last available cumulative protocol sample")
    print(f"{'Batch':>5} {'Clients':>7} {'Wait us':>7} {'Repeat':>6} {'Installed':>11} {'Empty':>10} {'Idle':>10} {'Ops/merged':>11} {'Full':>10}")
    for line in log.splitlines():
        if not line.startswith(("COMPLETE ", "FAILED ")):
            continue
        trial_dir = arm_dir / line.split(" ", 1)[1]
        manifest = trial_dir / "manifest.json"
        if not manifest.is_file():
            continue
        case = json.loads(manifest.read_text())["case"]
        last = {}
        samples = trial_dir / "protocol-samples.csv"
        if samples.is_file():
            with samples.open(newline="") as source:
                for sample in csv.DictReader(source):
                    if sample["replica"] == "0":
                        last = sample

        def count(field):
            value = last.get(field)
            return f"{int(value):,}" if value not in (None, "") else "-"

        merged, executed = last.get("merged"), last.get("executed")
        ratio = (f"{int(executed) / int(merged):.2f}"
                 if executed not in (None, "") and merged and int(merged) else "-")
        print(f"{case['consensus_batch']:>5} {case['total_clients']:>7} "
              f"{case['batch_wait_us']:>7} {case['repeat']:>6} "
              f"{count('installed'):>11} {count('empty'):>10} {count('idle'):>10} "
              f"{ratio:>11} {count('full_batches'):>10}", flush=True)
    print("Empty includes explicit idle; full counts locally submitted full batches. "
          "Ops/merged is cumulative executed operations per merged slot, including empty slots. "
          "A dash means unavailable, not zero.", flush=True)


def print_arm_log(path, arm_dir):
    if not path.is_file():
        return
    log = "\n" + path.read_text()
    _, marker, summary = log.partition("\nRESULTS ")
    print("RESULTS " + summary.split("\nOUTPUT ", 1)[0] if marker else log.strip(),
          flush=True)
    print_slot_counts(arm_dir, log)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--rate", type=int, default=1_300_000,
                        help="Offered ops/s; 0 selects closed-loop load")
    parser.add_argument("--repetitions", type=int, default=2)
    args = parser.parse_args()
    if args.rate < 0 or args.repetitions < 1:
        parser.error("rate must be nonnegative and repetitions positive")
    require_v14()

    from ceiling_sweep import Sweep
    from cluster import Topology

    topology = Path("experiments/topologies/apt5_three.json").resolve()
    base = json.loads(Path("experiments/suites/no-idle-proposals.json").read_text())
    base.update(repetitions=args.repetitions, profile=True, duration_seconds=10)
    common = dict(pipeline_lanes=[16], consensus_workers=[8],
                  total_clients=[250, 350], peer_workers=4, idle_proposals=[1],
                  pipeline_rounds=4, batch_spreader=[0], client_workers=4,
                  transport_batches=[64], batch_wait_us=[15, 500])
    # Sweep.run_arm sets offered_ops_s from its positional rates argument.
    # Do not pass a contradictory offered_ops_s override.
    arms = [
        ("batch64", dict(common, consensus_batches=[64])),
        ("batch128", dict(common, consensus_batches=[128])),
    ]
    topo = Topology.load(topology)
    if len(topo.replicas) != 3 or len(topo.clients) != 2 or set(topo.replicas) & set(topo.clients):
        parser.error("expected three dedicated replica hosts and two dedicated client hosts")

    def execute(root, dry_run):
        sweep = Sweep(root, topology, dry_run)
        sweep.base = base
        try:
            for index, (label, settings) in enumerate(arms, start=1):
                name = f"{index:02d}-{label}"
                try:
                    sweep.run_arm(name, [args.rate], **settings)
                finally:
                    if not dry_run:
                        print_arm_log(sweep.bundle / f"{name}.log", root / name)
        except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as exc:
            print(f"ERROR {exc}", file=sys.stderr, flush=True)
            sweep.failed = True
        finally:
            if not dry_run:
                sweep.publish(topo)
        return int(sweep.failed)

    with TemporaryDirectory(prefix="rabia-batch128-plan-") as temp:
        preview = execute(Path(temp), dry_run=True)
    if preview or args.dry_run:
        return preview
    results = Path("results").resolve()
    results.mkdir(exist_ok=True)
    return execute(Path(mkdtemp(prefix="batch128-", dir=results)), dry_run=False)


if __name__ == "__main__":
    sys.exit(main())
