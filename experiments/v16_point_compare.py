#!/usr/bin/env python3
"""Matched V15b.6/current-legacy/current-ordered point benchmark on CloudLab."""
import argparse
import csv
import hashlib
import json
import re
import shlex
import subprocess
import sys
import tarfile
from pathlib import Path
from statistics import fmean
from tempfile import mkdtemp

BASELINE = "b0b058dc8ae3227ba235836b41edb1a4f4905053"
SUITE = "experiments/suites/no-idle-proposals.json"
TOPOLOGY = "experiments/topologies/apt5_three.json"
MIB = 1024**2


def git(*args, **kwargs):
    return subprocess.run(["git", *args], check=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", default="HEAD")
    parser.add_argument("--reps", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--closed-loop", action="store_true",
                        help="also test scalar closed-loop for 10 seconds")
    parser.add_argument("--large", action="store_true",
                        help="also test 1 KiB and 4 KiB binary values")
    args = parser.parse_args()
    if not 1 <= args.reps <= 100:
        parser.error("--reps must be 1..100")
    repo = Path(git("rev-parse", "--show-toplevel", capture_output=True,
                    text=True).stdout.strip())
    candidate = git("rev-parse", f"{args.candidate}^{{commit}}",
                    cwd=repo, capture_output=True, text=True).stdout.strip()
    git("cat-file", "-e", f"{BASELINE}^{{commit}}", cwd=repo)
    base = json.loads(git("show", f"{BASELINE}:{SUITE}", cwd=repo,
                          capture_output=True).stdout)
    topo = json.loads(git("show", f"{BASELINE}:{TOPOLOGY}", cwd=repo,
                          capture_output=True).stdout)
    controller = next(n for n in topo["nodes"]
                      if n["id"] == topo["controller_node_id"])
    base.update(
        pipeline_lanes=[16], consensus_workers=[4], consensus_batches=[128],
        transport_batches=[64], total_clients=[250], batch_wait_us=[500],
        peer_workers=4, client_workers=4, server_cores=8, client_cores=16,
        pipeline_rounds=4, peer_batch=16, app_window=64,
        queue_capacity=65536, admission_operations=32768,
        client_connections=4096, keys=64, write_pct=50, batch_spreader=[0],
        idle_proposals=[1], idle_grace_us=[0], weak_mvc_all=[0],
        recovery_interval_ms=[1000], warmup_seconds=1, duration_seconds=5,
        drain_gap_seconds=1, request_timeout=10, repetitions=1, profile=True,
        admission_bytes=32*MIB, retained_client_bytes=512*MIB,
        retained_peer_bytes=512*MIB, peer_queue_bytes=64*MIB,
        binary_batch_target_bytes=256*1024,
        future_consensus_bytes_per_lane=4*MIB, catchup_page_bytes=4*MIB,
    )
    workloads = [
        ("scalar-1.3m", "scalar", 4, 8, 1_300_000),
        ("binary-8b-800k", "binary", 4, 8, 800_000),
        ("binary-8b-1.3m", "binary", 4, 8, 1_300_000),
        ("binary-256b-150k", "binary", 16, 256, 150_000),
    ]
    if args.large:
        workloads.extend([
            ("binary-1k-40k", "binary", 16, 1024, 40_000),
            ("binary-4k-10k", "binary", 16, 4096, 10_000),
        ])
    if args.closed_loop:
        workloads.append(("scalar-closed", "scalar", 4, 8, 0))
    versions = [
        ("v15b6", BASELINE, None),
        ("v16-legacy", candidate, 0),
        ("v16-ordered", candidate, 1),
    ]
    results = repo / "results"
    results.mkdir(exist_ok=True)
    root = Path(mkdtemp(prefix="v16b-point-", dir=results)).resolve()
    checkout = root / ".checkout"
    (root / "driver.py").write_bytes(Path(__file__).read_bytes())
    (root / "plan.json").write_text(json.dumps({
        "versions": versions, "workloads": workloads,
        "base": base, "repetitions": args.reps,
    }, indent=2) + "\n")
    rows = []
    failed = False

    def run_trial(workload, version, rep):
        name, protocol, kb, vb, rate = workload
        label, sha, ordered = version
        arm = root / f"rep-{rep+1:02d}" / name / label
        arm.mkdir(parents=True)
        suite = dict(base, name=f"{name}-{label}-r{rep+1}",
                     client_protocol=protocol, key_bytes=kb, value_bytes=vb,
                     offered_ops_s=[rate], seed=base["seed"]+rep*1000003)
        if rate == 0:
            suite.update(warmup_seconds=0, duration_seconds=10)
        if ordered is not None:
            suite["v16_point_bench"] = ordered
        suite_path = arm / "suite.json"
        suite_path.write_text(json.dumps(suite, indent=2) + "\n")
        output = arm / "run"
        print(f"\n=== {name} {label} rep={rep+1} commit={sha} ===", flush=True)
        git("worktree", "add", "--detach", str(checkout), sha, cwd=repo)
        try:
            cmd = [sys.executable, "-B", "-u", "experiments/run.py",
                   "--topology", TOPOLOGY, "--suite", str(suite_path),
                   "--out", str(output)]
            subprocess.run(cmd + ["--dry-run"], cwd=checkout, check=True)
            if args.dry_run:
                return True
            status = subprocess.run(cmd, cwd=checkout).returncode
            summary = output / "summary.csv"
            if not summary.is_file():
                print("MISSING SUMMARY", summary, flush=True)
                return False
            source = output / "source.json"
            source_ok = (source.is_file()
                         and json.loads(source.read_text())["commit"] == sha)
            with summary.open(newline="") as f:
                data = list(csv.DictReader(f))
            backend_ok = True
            if ordered is not None:
                marker = "v16-ordered-point" if ordered else "v15-fingerprint"
                logs = sorted(output.rglob("node-*-server.log"))
                backend_ok = (len(logs) == 3 and all(
                    f"EXPERIMENT application_backend={marker}" in
                    p.read_text(errors="replace") for p in logs))
                print(f"BACKEND {marker}: verified={backend_ok} logs={len(logs)}",
                      flush=True)
            for row in data:
                row.update(workload=name, version=label, commit=sha,
                           outer_repeat=rep+1, trial_path=str(arm.relative_to(root)),
                           source_verified=source_ok, backend_verified=backend_ok)
                rows.append(row)
                print("TRIAL", json.dumps({k: row.get(k) for k in (
                    "status", "ops_per_second", "p50_ms", "p95_ms",
                    "p99_ms", "p999_ms", "late", "rejected", "unknown",
                    "sampled_outbound_drops", "sampled_future_consensus_dropped",
                    "sampled_catchup_decisions", "sampled_batch_size",
                    "sampled_retained_peer_charged_bytes",
                )}), flush=True)
            for p in sorted(output.rglob("node-*-server.log")):
                last = next((line for line in reversed(
                    p.read_text(errors="replace").splitlines())
                    if line.startswith("rabia_stats ")), "")
                fields = dict(re.findall(r"(\w+)=(\S+)", last))
                if fields:
                    print(p.name, " ".join(
                        f"{k}={fields.get(k, 'n/a')}" for k in (
                            "installed", "learned", "executed", "admitted_ops",
                            "outbound_drops", "future_consensus_dropped",
                            "catchup_decisions", "retained_peer_charged_bytes",
                        )), flush=True)
            return (status == 0 and source_ok and backend_ok
                    and len(data) == 1 and data[0]["status"] == "OK")
        finally:
            git("worktree", "remove", str(checkout), cwd=repo)

    try:
        for rep in range(args.reps):
            for wi, workload in enumerate(workloads):
                # Rotate the 3 arms so the same version is not always first.
                offset = (rep + wi) % len(versions)
                order = versions[offset:] + versions[:offset]
                for version in order:
                    if not run_trial(workload, version, rep):
                        failed = True
                        break
                if failed:
                    break
            if failed:
                break
    finally:
        print("\nRESULTS", root, flush=True)
        if rows:
            with (root / "combined.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(dict.fromkeys(
                    k for row in rows for k in row)))
                writer.writeheader()
                writer.writerows(rows)
            print("\nWorkload                 Version          n         ops/s"
                  "       p50       p95       p99", flush=True)
            for workload in workloads:
                for label, _, _ in versions:
                    selected = [r for r in rows if r["workload"] == workload[0]
                                and r["version"] == label and r["status"] == "OK"
                                and r["source_verified"] and r["backend_verified"]]
                    values = []
                    for key in ("ops_per_second", "p50_ms", "p95_ms", "p99_ms"):
                        nums = [float(r[key]) for r in selected if r.get(key)]
                        values.append(f"{fmean(nums):,.2f}" if nums else "n/a")
                    print(f"{workload[0]:24s} {label:15s} {len(selected):2d} "
                          + " ".join(f"{x:>10s}" for x in values), flush=True)
        if not args.dry_run:
            archive = root / "bundle.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                for item in sorted(root.iterdir()):
                    if item.name not in ("bundle.tar.gz", ".checkout"):
                        tar.add(item, arcname=item.name)
            with archive.open("rb") as f:
                digest = hashlib.file_digest(f, "sha256").hexdigest()
            print(f"\nARCHIVE {archive}\nSHA256  {digest}", flush=True)
            print(shlex.join(["scp",
                  f"{topo['ssh_user']}@{controller['ssh_host']}:{archive}", "."]),
                  flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
