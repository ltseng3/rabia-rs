#!/usr/bin/env python3
"""Run the profiled CloudLab rate, replica CPU, connection and sustained sweeps."""
from __future__ import annotations

import argparse
import csv
import json
import os
from pathlib import Path
from statistics import mean
import subprocess
import sys
import tempfile

from cluster import Remote, Topology
from reporting import archive_results
from run import ROOT

RATES = (1_000_000, 1_050_000, 1_100_000, 1_200_000, 1_300_000)
SHORT_SECONDS = 10
LONG_SECONDS = 25
# Reserve headroom below the runtime's 1,000,000-slot lifetime limit.
PROJECTED_SLOT_BUDGET = 800_000


def paired(rows, offered, **filters):
    runs = [r for r in rows if r["status"] == "OK" and int(r["offered_ops_s"]) == offered
            and all(int(r[k]) == v for k, v in filters.items())]
    return runs if sorted(int(r["repeat"]) for r in runs) == [0, 1] else []


def response_curve(rows):
    slots = [(rate, paired(rows, rate)) for rate in RATES]
    complete = [(rate, runs) for rate, runs in slots if runs]
    if not complete:
        raise RuntimeError("rate sweep has no load with two successful repetitions")
    for i, (rate, runs) in enumerate(complete):
        if all(float(r["ops_per_second"]) < 0.98 * rate for r in runs):
            return [r for r, _ in complete[i:i + 2]]
    return [complete[-1][0]]


def selected_rows(groups, rate):
    candidates = [runs for runs in groups if runs]
    if not candidates:
        raise RuntimeError(f"no complete comparison at {rate:,} offered ops/s")

    def score(runs):
        return (mean(float(r["ops_per_second"]) for r in runs),
                -mean(float(r["p99_ms"] or "inf") for r in runs))

    return max(candidates, key=score)


def sustained_seconds(rows, warmup_seconds):
    if any(not r.get("sampled_r0_merged") for r in rows):
        raise RuntimeError("sustained window needs observed merged-slot counts")
    short_slots = max(int(r["sampled_r0_merged"]) for r in rows)
    if short_slots <= 0:
        raise RuntimeError("sustained window needs positive merged-slot counts")
    # Use the whole short trial's count as work done in its measured window.
    max_seconds = PROJECTED_SLOT_BUDGET * SHORT_SECONDS // short_slots
    seconds = min(LONG_SECONDS, max_seconds - warmup_seconds)
    if seconds <= SHORT_SECONDS:
        raise RuntimeError("observed slot use leaves insufficient room for a longer trial")
    return seconds


class Sweep:
    def __init__(self, root, topology_path, dry_run):
        self.root = root
        self.topology_path = topology_path
        self.dry_run = dry_run
        self.bundle = root / "bundle"
        self.bundle.mkdir()
        self.base = json.loads((ROOT / "experiments/suites/replica-profile.json").read_text())
        self.base.update(server_cores=8, peer_workers=3, client_cores=6,
                         total_clients=[256], duration_seconds=SHORT_SECONDS, repetitions=2)
        self.rows = []
        self.arms = {}
        self.failed = False

    def run_arm(self, name, rates, **overrides):
        suite_path = self.bundle / f"{name}.json"
        suite = self.base | overrides | dict(name=name, offered_ops_s=list(rates))
        suite_path.write_text(json.dumps(suite, indent=2) + "\n")
        out = self.root / name
        argv = [sys.executable, str(ROOT / "experiments/run.py"),
                "--topology", str(self.topology_path), "--suite", str(suite_path),
                "--out", str(out)]
        print(f"\nARM {name}  cores={suite['server_cores']}  peers={suite['peer_workers']}"
              f"  clients={suite['total_clients']}  offered={suite['offered_ops_s']}"
              f"  window={suite['duration_seconds']}s", flush=True)
        if self.dry_run:
            subprocess.run([*argv, "--dry-run"], cwd=ROOT, check=True)
            return []
        log = self.bundle / f"{name}.log"
        print(f"LOG {log}", flush=True)
        with log.open("w") as f:
            rc = subprocess.run(argv, cwd=ROOT, stdin=subprocess.DEVNULL,
                                stdout=f, stderr=subprocess.STDOUT).returncode
        self.arms[name] = {"exit_code": rc}
        summary = out / "summary.csv"
        if summary.is_file():
            with summary.open(newline="") as f:
                rows = [dict(arm=name, **r) for r in csv.DictReader(f)]
            self.rows.extend(rows)
            for r in rows:
                sent = f"{float(r['sent_ops_s']):,.0f}" if r["sent_ops_s"] else "-"
                completed = f"{float(r['ops_per_second']):,.0f}" if r["ops_per_second"] else "-"
                print(f"  offer={int(r['offered_ops_s']):>9,} repeat={r['repeat']} {r['status']:<6}"
                      f" sent={sent:>9} completed={completed:>9} p99_ms={r['p99_ms'] or '-':>6}",
                      flush=True)
        else:
            rows = []
        archive = out.with_name(out.name + ".tar.gz")
        if archive.is_file():
            os.link(archive, self.bundle / archive.name)
        self.failed |= rc != 0
        if not archive.is_file():
            raise RuntimeError(f"{name} produced no finalized archive. See {log}")
        if rc:
            for path in out.glob("*/manifest.json"):
                m = json.loads(path.read_text())
                if m.get("abort_sweep") or m.get("cleanup_errors"):
                    raise RuntimeError(f"{name} stopped on a sweep-wide prerequisite. See {log}")
        return rows

    def execute(self):
        curve = self.run_arm("01-rate", RATES)
        rates = [1_100_000, 1_200_000] if self.dry_run else response_curve(curve)
        pressure = rates[-1]
        print(f"\nSELECTED LOADS {', '.join(f'{r:,}' for r in rates)} ops/s", flush=True)
        hardware = []
        for cores, peers in ((8, 3), (8, 4), (10, 3), (10, 4)):
            rows = self.run_arm(f"02-cores{cores}-peers{peers}", rates,
                                server_cores=cores, peer_workers=peers)
            hardware.append(paired(rows, pressure))
        if self.dry_run:
            cores, peers = 8, 3
        else:
            winner = selected_rows(hardware, pressure)[0]
            cores, peers = int(winner["server_cores"]), int(winner["peer_workers"])
        rows = self.run_arm("03-connections", rates, server_cores=cores, peer_workers=peers,
                            total_clients=[192, 256, 320])
        if self.dry_run:
            clients, seconds = 256, LONG_SECONDS
        else:
            winner = selected_rows([paired(rows, pressure, total_clients=n) for n in (192, 256, 320)], pressure)
            clients = int(winner[0]["total_clients"])
            seconds = sustained_seconds(winner, self.base["warmup_seconds"])
        self.run_arm("04-sustained", [pressure], server_cores=cores, peer_workers=peers,
                     total_clients=[clients], duration_seconds=seconds)

    def publish(self, topo):
        (self.bundle / "arm-status.json").write_text(json.dumps(self.arms, indent=2) + "\n")
        if self.rows:
            with (self.bundle / "combined.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(self.rows[0]))
                writer.writeheader()
                writer.writerows(self.rows)
        print(f"\nCOLLECTED {sum(r['status'] == 'OK' for r in self.rows)}/{len(self.rows)} successful trial rows",
              flush=True)
        remote = Remote(topo.ssh_user, local_node_id=topo.controller_node_id)
        archive_results(self.bundle, remote, topo.by_id(topo.controller_node_id))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path,
                        default=ROOT / "experiments/topologies/apt5_three.json")
    parser.add_argument("--dry-run", action="store_true",
                        help="preview a full 40-trial plan with illustrative follow-up selections")
    args = parser.parse_args()
    topo = Topology.load(args.topology)
    if len(topo.replicas) != 3 or len(topo.clients) != 2 or set(topo.replicas) & set(topo.clients):
        parser.error("this sweep uses three dedicated replica hosts and two dedicated client hosts")
    topology_path = args.topology.resolve()
    if args.dry_run:
        with tempfile.TemporaryDirectory(prefix="rabia-ceiling-") as tmp:
            Sweep(Path(tmp), topology_path, True).execute()
        return 0
    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="ceiling-", dir=results))
    sweep = Sweep(root, topology_path, False)
    print(f"OUTPUT {root}", flush=True)
    try:
        sweep.execute()
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"ERROR {exc}", file=sys.stderr, flush=True)
        sweep.failed = True
    finally:
        sweep.publish(topo)
    return int(sweep.failed)


if __name__ == "__main__":
    sys.exit(main())
