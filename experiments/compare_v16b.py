#!/usr/bin/env python3
"""Run the isolated V16b kernel and the matched V15 CloudLab serving-path sweep."""

import argparse
import csv
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path
from statistics import fmean
from tempfile import mkdtemp


V15A = "71d0624f92a197dca1d7cfdaffaa1680a60a3921"
V15B4 = "eb27f58217082905c68494469cd2c9d276d70547"
V15B6 = "b0b058dc8ae3227ba235836b41edb1a4f4905053"
V14 = "199ac463020c12c445bfa92da183d78e7765fa3b"
TOPOLOGY = "experiments/topologies/apt5_three.json"
METRICS = ("ops_per_second", "p50_ms", "p95_ms", "p99_ms")


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def command(args, checkout, log=None, dry_run=False):
    print(shlex.join(map(str, args)), flush=True)
    if dry_run:
        return
    if log is None:
        run = subprocess.run(args, cwd=checkout)
    else:
        with log.open("w") as output:
            run = subprocess.run(args, cwd=checkout, stdout=output, stderr=subprocess.STDOUT)
        print(log.read_text(), end="", flush=True)
    if run.returncode:
        raise SystemExit(f"Command exited {run.returncode}. See {log or checkout.parent} for evidence.")


def kernel(checkout, output, etcd, dry_run):
    cargo = shutil.which("cargo")
    if cargo is None:
        rustup_cargo = Path.home() / ".cargo/bin/cargo"
        if rustup_cargo.is_file():
            cargo = str(rustup_cargo)
        elif dry_run:
            cargo = "cargo"
        else:
            raise SystemExit("The kernel checks need Rust 1.99.1 and Cargo on the CloudLab controller.")
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", "target"))
    if not target_dir.is_absolute():
        target_dir = checkout / target_dir
    output.mkdir()
    cargo_options = ["--locked", "--release", "--target-dir", target_dir]
    command([cargo, "test", *cargo_options, "--lib", "v16_application::tests"],
            checkout, output / "tests.log", dry_run)
    command([cargo, "build", *cargo_options, "--example", "v16b_timing"],
            checkout, output / "build-timing.log", dry_run)
    examples = target_dir / "release/examples"
    command([examples / "v16b_timing"], checkout, output / "timing.csv", dry_run)
    if etcd is not None:
        command([cargo, "build", *cargo_options, "--example", "v16b_oracle"],
                checkout, output / "build-oracle.log", dry_run)
        locked = (checkout / "reference/v16-etcd.sha256").read_text().splitlines()
        digest = next(line.split()[0] for line in locked if line.split()[1] == "etcd")
        command([sys.executable, "-B", "-u", "checks/v16_etcd_oracle.py", "--etcd", etcd,
                 "--sha256", digest, "--candidate", examples / "v16b_oracle",
                 "--out", output / "oracle"], checkout, output / "oracle.log", dry_run)


def trial_means(name, output, reps):
    summary = output / "summary.csv"
    with summary.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != reps or any(row["status"] != "OK" for row in rows):
        raise SystemExit(f"{name} has incomplete trials. See {summary}")
    samples = [[float(row[key]) if row[key] else None for key in METRICS] for row in rows]
    print(f"\n{name}  |  ops/s  p50 ms  p95 ms  p99 ms  late  rejected")
    for index, (row, sample) in enumerate(zip(rows, samples, strict=True), 1):
        print(f"  trial {index}: {numbers(sample)}  {row['late']}  {row['rejected']}")
    return [fmean(column) if None not in column else None for column in zip(*samples, strict=True)]


def numbers(values):
    return "  ".join(f"{value:,.2f}" if value is not None else "n/a" for value in values)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", default="HEAD", help="V16b Git ref, resolved to a commit before running")
    parser.add_argument("--reps", default=os.getenv("REPS", "1"), type=int)
    parser.add_argument("--dry-run", action="store_true", default=os.getenv("DRY_RUN") == "1")
    parser.add_argument("--kernel-only", action="store_true", help="run locally on the controller without SSH")
    parser.add_argument("--etcd", type=Path, help="also run the differential oracle with this locked etcd 3.6.15 binary")
    parser.add_argument("--topology", type=Path, help="override the three-replica APT5 topology")
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps must be at least 1")
    etcd = args.etcd.resolve(strict=True) if args.etcd else None
    custom_topology = args.topology.resolve(strict=True) if args.topology else None
    repo = Path(git("rev-parse", "--show-toplevel"))
    os.chdir(repo)
    candidate = git("rev-parse", "--verify", "--end-of-options", f"{args.candidate}^{{commit}}")
    versions = [("v16b", candidate)] if args.kernel_only else [("v15b.6", V15B6), ("v16b", candidate)]
    if not args.kernel_only and os.getenv("WITH_V15_HISTORY") == "1":
        versions[:0] = [("v15a", V15A), ("v15b.4", V15B4)]
    if not args.kernel_only and os.getenv("WITH_V14") == "1":
        versions.insert(0, ("v14", V14))
    for _, commit in versions:
        git("cat-file", "-e", f"{commit}^{{commit}}")

    results = repo / "results"
    results.mkdir(exist_ok=True)
    root = Path(mkdtemp(prefix="v16b-quick-", dir=results))
    print(f"RESULTS  {root}", flush=True)
    checkout = root / ".checkout"
    topology = root / "topology.json"
    topology.write_text(custom_topology.read_text() if custom_topology else git("show", f"{V15A}:{TOPOLOGY}") + "\n")
    topo = json.loads(topology.read_text())
    controller = next(node for node in topo["nodes"] if node["id"] == topo["controller_node_id"])

    suite_name = "experiments/suites/no-idle-proposals.json"
    base = json.loads(git("show", f"{V15A}:{suite_name}"))
    base.update(
        pipeline_lanes=[16], consensus_workers=[4], consensus_batches=[128],
        transport_batches=[64], total_clients=[250], batch_wait_us=[500],
        offered_ops_s=[0], peer_workers=4, client_workers=4, server_cores=8,
        client_cores=16, pipeline_rounds=4, batch_spreader=[0], idle_proposals=[1],
        idle_grace_us=[0], weak_mvc_all=[0], recovery_interval_ms=[1000],
        warmup_seconds=0, duration_seconds=10, repetitions=args.reps, profile=True,
    )
    (root / "commits.json").write_text(json.dumps(dict(versions), indent=2) + "\n")

    # Run the isolated kernel before the network sweep so a later SSH or
    # preflight failure does not obscure the candidate's own results.
    git("worktree", "add", "--detach", str(checkout), candidate)
    try:
        print(f"\n=== V16b kernel on the controller  {candidate} ===", flush=True)
        kernel(checkout, root / "kernel", etcd, args.dry_run)
    finally:
        git("worktree", "remove", str(checkout))

    means = {}
    if not args.kernel_only:
        print("\nThe CloudLab serving-path sweep exercises the existing application store.", flush=True)
        for name, commit in versions:
            arm = root / name
            arm.mkdir()
            suite = arm / "suite.json"
            suite.write_text(json.dumps(dict(base, name=f"{name}-quick"), indent=2) + "\n")
            output = arm / "run"
            print(f"\n=== {name}  {commit} ===", flush=True)
            git("worktree", "add", "--detach", str(checkout), commit)
            try:
                args_run = [sys.executable, "-B", "-u", "experiments/run.py", "--topology", topology,
                            "--suite", suite, "--out", output]
                # The repository harness creates and checks the actual plan.
                command(args_run + (["--dry-run"] if args.dry_run else []), checkout)
            finally:
                git("worktree", "remove", str(checkout))
            if not args.dry_run:
                means[name] = trial_means(name, output, args.reps)

    if args.dry_run:
        return
    if means:
        print("\nVersion     mean ops/s  mean trial p50 ms  mean trial p95 ms  mean trial p99 ms")
        for name, values in means.items():
            print(f"{name:10}  {numbers(values)}")
    archive = root / "bundle.tar.gz"
    with tarfile.open(archive, "w:gz") as output:
        items = ["commits.json", "topology.json", "kernel", *means]
        for item in items:
            output.add(root / item, arcname=item)
    with archive.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    print(f"\nARCHIVE  {archive}\nSHA256   {digest}")
    if not args.kernel_only:
        print(shlex.join(["scp", f"{topo['ssh_user']}@{controller['ssh_host']}:{archive}", "."]))


if __name__ == "__main__":
    main()
