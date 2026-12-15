#!/usr/bin/env python3
"""V14 fault-free all-member Weak-MVC / recovery-clock factorial experiment."""
import argparse
import csv
import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from tempfile import mkdtemp

from run import ROOT


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workers", type=int, nargs="+", default=[4])
    p.add_argument("--batch", type=int, nargs="+", choices=[64, 128], default=[64])
    p.add_argument("--repetitions", type=int, default=2)
    p.add_argument("--all-only", action="store_true", help="only all-n / 1000 ms")
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()
    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    root = Path(mkdtemp(prefix="v14-all-n-", dir=results))
    suite = json.loads((ROOT / "experiments/suites/no-idle-proposals.json").read_text())
    suite.update(name="v14-all-n", pipeline_lanes=[16], consensus_workers=a.workers,
                 consensus_batches=a.batch, transport_batches=[64], total_clients=[250],
                 peer_workers=4, client_workers=4, server_cores=8, client_cores=6,
                 pipeline_rounds=4, batch_wait_us=[15], batch_spreader=[0],
                 idle_proposals=[1], idle_grace_us=[0], offered_ops_s=[1300000],
                 warmup_seconds=0, duration_seconds=10, repetitions=a.repetitions,
                 profile=True, weak_mvc_all=[1] if a.all_only else [0, 1],
                 recovery_interval_ms=[1000] if a.all_only else [200, 1000])
    suite_path = root / "suite-input.json"
    suite_path.write_text(json.dumps(suite, indent=2) + "\n")
    out = root / "run"
    cmd = [sys.executable, str(ROOT / "experiments/run.py"),
           "--topology", str(ROOT / "experiments/topologies/apt5_three.json"),
           "--suite", str(suite_path), "--out", str(out)]
    print("V14 EXPERIMENT", root, flush=True)
    subprocess.run(["git", "log", "-1", "--oneline"], cwd=ROOT, check=True)
    print("SUITE", json.dumps(suite, sort_keys=True), flush=True)
    subprocess.run([*cmd, "--dry-run"], cwd=ROOT, check=True)
    if a.dry_run:
        return 0
    rc = subprocess.run(cmd, cwd=ROOT).returncode
    print("\nPER-REPLICA COUNTERS (first to last available sample; includes startup/drain)", flush=True)
    keys = ("installed", "empty", "idle", "local_decisions", "learned",
            "catchup_requests", "catchup_decisions", "batch_decodes",
            "submitted_batches", "batch_replays")
    for path in sorted(out.glob("*/protocol-samples.csv")):
        print("\n" + path.parent.name)
        nodes = defaultdict(list)
        with path.open() as f:
            for row in csv.DictReader(f):
                nodes[int(row["node"])].append(row)
        print(f"{'Node':>5} " + " ".join(f"{key:>20}" for key in keys) + "  learned%")
        for node, rows in sorted(nodes.items()):
            def delta(key):
                try:
                    return int(rows[-1][key]) - int(rows[0][key])
                except (KeyError, ValueError):
                    return None
            vals = [delta(k) for k in keys]
            installed, learned = delta("installed"), delta("learned")
            pct = 100 * learned / installed if installed and learned is not None else None
            print(f"{node:>5} " + " ".join(f"{v:>20,}" if v is not None else f"{'-':>20}" for v in vals)
                  + (f"  {pct:7.2f}" if pct is not None else "        -"))
    print("RESULTS", out, flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
