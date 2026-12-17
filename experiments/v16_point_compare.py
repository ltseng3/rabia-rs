#!/usr/bin/env python3
"""Matched V15b.6/current-legacy/current-ordered point benchmark on CloudLab."""
import argparse
import csv
import hashlib
import json
import math
import re
import shlex
import subprocess
import sys
import tarfile
from pathlib import Path
from statistics import fmean
from tempfile import mkdtemp
from deployment_cleanup import controller_for, require_space, cleanup_pinned

BASELINE = "b0b058dc8ae3227ba235836b41edb1a4f4905053"
SUITE = "experiments/suites/no-idle-proposals.json"
TOPOLOGY = "experiments/topologies/apt5_three.json"
MIB = 1024**2


def git(*args, **kwargs):
    return subprocess.run(["git", *args], check=True, **kwargs)


def profile_cost(output, rate):
    """Aggregate measured thread utilization / completed rate, not elapsed stage time."""
    paths = list(output.glob("*/profile-threads.csv"))
    coverage = list(output.glob("*/profile-coverage.csv"))
    if len(paths) != 1 or len(coverage) != 1 or not math.isfinite(rate) or rate <= 0:
        raise ValueError("missing/ambiguous CPU evidence or invalid completed rate")
    with paths[0].open(newline="") as f:
        threads = list(csv.DictReader(f))
    with coverage[0].open(newline="") as f:
        covers = list(csv.DictReader(f))
    nodes = {r["node"] for r in threads}
    if len(nodes) != 3 or {r["node"] for r in covers} != nodes or len(covers) != 3:
        raise ValueError("expected CPU evidence from all three replicas")
    apply = [float(r["cpu_pct"]) for r in threads if r["thread"] == "rabia-apply"]
    if len(apply) != 3 or {r["node"] for r in threads if r["thread"] == "rabia-apply"} != nodes:
        raise ValueError("expected one application owner per replica")
    cpu = [float(r["cpu_pct"]) for r in threads]
    if any(not math.isfinite(v) or v < 0 for v in cpu):
        raise ValueError("invalid CPU utilization")
    return dict(
        server_cpu_us_per_op=sum(cpu) * 10000 / rate,
        apply_cpu_us_per_op=sum(apply) * 10000 / rate,
        max_apply_cpu_pct=max(apply),
        omitted_profile_threads=sum(int(r["omitted_threads"]) for r in covers),
    )


def effective_sample_every(maximum, offered_rate, duration, batch_size):
    # Target roughly 64 samples in the scheduled window even if batches
    # are full. This is a planning heuristic, not a coverage guarantee.
    return min(maximum, max(1, offered_rate * duration // (batch_size * 64)))


def rotated(versions, rep, workload_index):
    offset = (rep + workload_index) % len(versions)
    return versions[offset:] + versions[:offset]


def main(d_repeat=False):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", default="HEAD")
    parser.add_argument("--reps", type=int, default=3 if d_repeat else 1)
    if d_repeat:
        parser.add_argument("--sample-every", type=int, default=256,
                            help="maximum sample interval; lower at low offered rates")
        parser.add_argument("--large-rate", type=int, default=10_000)
        parser.add_argument("--pool-diagnostic", action="store_true")
        parser.add_argument("--no-profile", action="store_true")
        parser.add_argument("--operation-mix-controls", action="store_true")
        parser.add_argument("--workload", action="append", help="repeatable workload name filter")
    parser.add_argument("--dry-run", action="store_true")
    if not d_repeat:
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
    if not d_repeat and args.large:
        workloads.extend([
            ("binary-1k-40k", "binary", 16, 1024, 40_000),
            ("binary-4k-10k", "binary", 16, 4096, 10_000),
        ])
    if not d_repeat and args.closed_loop:
        workloads.append(("scalar-closed", "scalar", 4, 8, 0))
    versions = [
        ("v15b6", BASELINE, None, 0, 0),
        ("v16-legacy", candidate, 0, 0, 0),
        ("v16-ordered", candidate, 1, 0, 0),
    ]
    if d_repeat:
        if not 1 <= args.sample_every <= 65536:
            parser.error("--sample-every must be 1..65536")
        if not 1 <= args.large_rate <= 10_000:
            parser.error("--large-rate must be 1..10000 (conservative initial 4KiB bound)")
        point_parent = "7b28c116a0e572a57139e6aefef7f64d29845b5a"
        policy_checkpoint = "6419aeb2a64bee4b39e68aea25c5c0ca299e3c9c"
        for sha in (point_parent, policy_checkpoint):
            git("cat-file", "-e", f"{sha}^{{commit}}", cwd=repo)
        git("merge-base", "--is-ancestor", policy_checkpoint, candidate, cwd=repo)
        base["profile"] = not args.no_profile
        workloads = [
            ("scalar-800k", "scalar", 4, 8, 800_000),
            ("scalar-1.3m", "scalar", 4, 8, 1_300_000),
            ("binary-8b-400k", "binary", 4, 8, 400_000),
            ("binary-8b-800k", "binary", 4, 8, 800_000),
            ("binary-8b-1.3m", "binary", 4, 8, 1_300_000),
            ("binary-256b-150k", "binary", 4, 256, 150_000),
            ("binary-4k", "binary", 4, 4096, args.large_rate),
        ]
        if args.operation_mix_controls:
            workloads.extend([
                ("binary-read-only", "binary", 4, 8, 400_000),
                ("binary-write-only", "binary", 4, 8, 400_000),
            ])
        versions = [
            ("v15b6", BASELINE, None, 0, 0),
            ("point-parent", point_parent, 1, 0, 0),
            ("policy-checkpoint", policy_checkpoint, 1, 0, 0),
            ("instrumented-off", candidate, 1, 0, 0),
            ("instrumented-on", candidate, 1, args.sample_every, 0),
        ]
        if args.pool_diagnostic:
            versions.append(("pool-diagnostic", candidate, 1, args.sample_every, 1))
        if args.workload:
            names = {w[0] for w in workloads}
            if not set(args.workload) <= names:
                parser.error(f"unknown workload; choose from {', '.join(sorted(names))}")
            workloads = [w for w in workloads if w[0] in args.workload]
        git("cat-file", "-e", f"{candidate}:src/runtime/v16_profile.rs", cwd=repo)
    results = repo / "results"
    results.mkdir(exist_ok=True)
    root = Path(mkdtemp(prefix="v16b-d-repeat-" if d_repeat else "v16b-point-",
                        dir=results)).resolve()
    checkout = root / ".checkout"
    (root / "driver.py").write_bytes(Path(__file__).read_bytes())
    if d_repeat:
        (root / "v16_point_compare.py").write_bytes(Path(__file__).read_bytes())
        (root / "v16_d_repeat.py").write_bytes(
            Path(__file__).with_name("v16_d_repeat.py").read_bytes())
    (root / "topology.json").write_text(json.dumps(topo, indent=2) + "\n")
    (root / "plan.json").write_text(json.dumps({
        "versions": versions, "workloads": workloads,
        "base": base, "repetitions": args.reps, "d_repeat": d_repeat,
    }, indent=2) + "\n")
    rows = []
    failed = False

    def run_trial(workload, version, rep):
        name, protocol, kb, vb, rate = workload
        label, sha, ordered, sample_every, pool_snapshot = version
        if d_repeat and sample_every:
            sample_every = effective_sample_every(
                sample_every, rate, base["duration_seconds"], base["consensus_batches"][0])
        arm = root / f"rep-{rep+1:02d}" / name / label
        arm.mkdir(parents=True)
        suite = dict(base, name=f"{name}-{label}-r{rep+1}",
                     client_protocol=protocol, key_bytes=kb, value_bytes=vb,
                     offered_ops_s=[rate], seed=base["seed"]+rep*1000003)
        if rate == 0:
            suite.update(warmup_seconds=0, duration_seconds=10)
        if ordered is not None:
            suite["v16_point_bench"] = ordered
        if d_repeat and sha == candidate and label.startswith(("instrumented-", "pool-")):
            suite.update(v16_sample_every=sample_every, v16_pool_snapshot=pool_snapshot)
        if name == "binary-read-only":
            suite["write_pct"] = 0
        elif name == "binary-write-only":
            suite["write_pct"] = 100
        suite_path = arm / "suite.json"
        suite_path.write_text(json.dumps(suite, indent=2) + "\n")
        output = arm / "run"
        print(f"\n=== {name} {label} rep={rep+1} commit={sha} ===", flush=True)
        git("worktree", "add", "--detach", str(checkout), sha, cwd=repo)
        try:
            cmd = [sys.executable, "-B", "-u", "experiments/run.py",
                   "--topology", str(root / "topology.json"), "--suite", str(suite_path),
                   "--out", str(output)]
            subprocess.run(cmd + ["--dry-run"], cwd=checkout, check=True)
            if args.dry_run:
                return True
            remote, nodes = controller_for(topo)
            require_space(remote, nodes, arm)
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
            hashes_path = output / "binary-hashes.json"
            hashes = json.loads(hashes_path.read_text()) if hashes_path.is_file() else {}
            hashes_ok = len(hashes) == 3 and len(set(hashes.values())) == 1
            diagnostic_ok = True
            if d_repeat and label.startswith(("instrumented-", "pool-")):
                logs = sorted(output.rglob("node-*-server.log"))
                marker = (f"EXPERIMENT v16_sample_every={sample_every} "
                          f"v16_pool_snapshot={pool_snapshot}")
                diagnostic_ok = len(logs) == 3 and all(
                    marker in log.read_text(errors="replace") for log in logs)
                if sample_every:
                    diagnostic_ok &= all(
                        "rabia_v16_identity " in log.read_text(errors="replace")
                        and "rabia_v16_stage owner=ordered_apply" in log.read_text(errors="replace")
                        for log in logs)
                else:
                    diagnostic_ok &= all(
                        "rabia_v16_stage " not in log.read_text(errors="replace")
                        and "rabia_v16_identity " not in log.read_text(errors="replace")
                        for log in logs)
                if pool_snapshot:
                    diagnostic_ok &= all(
                        "rabia_v16_pool " in log.read_text(errors="replace") for log in logs)
            for row in data:
                if d_repeat and base["profile"] and row["status"] == "OK":
                    try:
                        row.update(profile_cost(output, float(row["ops_per_second"])))
                    except (OSError, ValueError, KeyError) as exc:
                        print(f"CPU EVIDENCE INVALID: {exc}", flush=True)
                        diagnostic_ok = False
                row.update(workload=name, version=label, commit=sha,
                           outer_repeat=rep+1, trial_path=str(arm.relative_to(root)),
                           source_verified=source_ok, backend_verified=backend_ok,
                           hashes_verified=hashes_ok, diagnostics_verified=diagnostic_ok,
                           v16_sample_every=sample_every, v16_pool_snapshot=pool_snapshot)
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
            ok = (status == 0 and source_ok and backend_ok and hashes_ok and diagnostic_ok
                  and len(data) == 1 and data[0]["status"] == "OK")
            if ok:
                cleanup_pinned(output, sha, 1)
            return ok
        finally:
            git("worktree", "remove", str(checkout), cwd=repo)

    try:
        for rep in range(args.reps):
            for wi, workload in enumerate(workloads):
                # Rotate arms so the same version is not always first.
                order = rotated(versions, rep, wi)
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
                for label, _, _, _, _ in versions:
                    selected = [r for r in rows if r["workload"] == workload[0]
                                and r["version"] == label and r["status"] == "OK"
                                and r["source_verified"] and r["backend_verified"]
                                and r["hashes_verified"] and r["diagnostics_verified"]]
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
