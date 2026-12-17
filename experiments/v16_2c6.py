#!/usr/bin/env python3
"""V16b.2c.6: sequential, pinned, short-trial qualification on CloudLab."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path
from deployment_cleanup import controller_for, require_space, cleanup_pinned

BASE = "5a8fcd1f9abde547f950bd29aca1e3e85e396f02"
STORAGE = "46d45c78b95399f703f94efc0e360d76cd6498b3"
CANDIDATE = "23e6471dc37209ef215609d268e6774e5b6439cd"
ARMS = (("5d1", BASE), ("5d3", CANDIDATE))
HISTORY = ("scalar-800k", "scalar-1.3m", "binary-8b-400k",
           "binary-8b-800k", "binary-256b-150k", "binary-4k",
           "binary-read-only", "binary-write-only")
# The distributed generator has one value size per run; true populated
# read hits are covered by the local kernel. No new load/retention cap.
CONTROLS = (
    ("keys-1k", 1024, 4, 8, 50, 400_000),
    ("keys-16k", 16384, 4, 8, 50, 400_000),
    ("keys-131k", 131072, 4, 8, 50, 400_000),
    ("empty", 1024, 4, 0, 50, 400_000),
    ("threshold-9", 1024, 4, 9, 50, 400_000),
    ("heap-32", 16384, 4, 32, 50, 400_000),
    ("heap-256", 16384, 16, 256, 50, 100_000),
    ("heap-4096", 1024, 16, 4096, 50, 10_000),
    ("read-miss", 1024, 4, 8, 0, 400_000),
    ("write-only", 1024, 4, 8, 100, 400_000),
)
KERNEL_SHAPES = tuple((64, v) for v in (0, 1, 4, 7, 8, 9, 16, 32, 64, 256, 4096)) + (
    (1024, 8), (16384, 8), (131072, 8), (16384, 256),
)
STAGES = ("headline", "capacity", "kernel", "controls", "history")
ZERO_FIELDS = (
    "rejected", "unknown", "reported_drops", "sampled_outbound_drops",
    "sampled_future_consensus_dropped", "sampled_outbound_count_drops",
    "sampled_outbound_byte_drops", "sampled_future_consensus_count_drops",
    "sampled_future_consensus_byte_drops", "sampled_future_consensus_slot_drops",
    "sampled_retained_client_refusals", "sampled_retained_peer_refusals",
)


def git(repo, *args):
    return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def dump(path, obj):
    path.write_text(json.dumps(obj, indent=2) + "\n")


def order(items, rep, index):
    offset = (rep + index) % len(items)
    return items[offset:] + items[:offset]


def plan_cases(c, d, reps, headline_reps, arms=ARMS):
    cases = []
    for rep in range(headline_reps):
        for wi, (label, template) in enumerate((("c", c), ("d", d))):
            rates = template["offered_ops_s"] if rep < reps else [2_050_000]
            for arm, sha in order(arms, rep, wi):
                suite = dict(template, offered_ops_s=rates, repetitions=1,
                             seed=2026 + rep * 1000003,
                             name=f"2c6-{label}-{arm}-r{rep+1}")
                cases.append(("capacity", label, rep, arm, sha, suite))
    for rep in range(reps):
        for wi, (label, keys, kb, vb, writes, rate) in enumerate(CONTROLS):
            for arm, sha in order(arms, rep, wi):
                suite = dict(c, keys=keys, key_bytes=kb, value_bytes=vb,
                             write_pct=writes, offered_ops_s=[rate], repetitions=1,
                             seed=2026 + rep * 1000003,
                             name=f"2c6-{label}-{arm}-r{rep+1}")
                cases.append(("controls", label, rep, arm, sha, suite))
    return cases


def run_logged(cmd, cwd, log, env=None):
    print("RUN", log, flush=True)
    import os
    with log.open("w") as f:
        f.write("COMMAND " + json.dumps([str(x) for x in cmd]) + "\n")
        if env:
            f.write("ENV " + json.dumps(env, sort_keys=True) + "\n")
        f.flush()
        rc = subprocess.run(cmd, cwd=cwd, stdout=f, stderr=subprocess.STDOUT,
                            env=dict(os.environ, **(env or {}))).returncode
        f.write(f"\nEXIT {rc}\n")
    if rc:
        raise RuntimeError(f"exit {rc}; see {log}")


def read_csv(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def audit(output, sha, suite):
    source = json.loads((output / "source.json").read_text())
    hashes = json.loads((output / "binary-hashes.json").read_text())
    if source["commit"] != sha or len(hashes) != 3 or len(set(hashes.values())) != 1:
        raise ValueError(f"source or binary evidence mismatch: {output}")
    manifests = sorted(output.glob("*/manifest.json"))
    if len(manifests) != len(suite["offered_ops_s"]):
        raise ValueError(f"incomplete manifests: {output}")
    rows = []
    for path in manifests:
        m = json.loads(path.read_text())
        if (not m["valid"] or not m["execution_complete"] or
                any(m[k] for k in ("errors", "collection_errors", "cleanup_errors"))):
            raise ValueError(f"invalid manifest: {path}")
        case = m["case"]
        row = m["summary"]
        for field in ("keys", "key_bytes", "value_bytes", "write_pct", "seed",
                      "server_cores", "peer_workers", "duration_seconds",
                      "v16_point_bench", "v16_sample_every", "v16_pool_snapshot"):
            if case[field] != suite[field]:
                raise ValueError(f"configuration mismatch {field}: {path}")
        if row["status"] != "OK" or case["offered_ops_s"] not in suite["offered_ops_s"]:
            raise ValueError(f"invalid trial summary: {path}")
        threads = read_csv(path.parent / "profile-threads.csv")
        covers = read_csv(path.parent / "profile-coverage.csv")
        nodes = {x["node"] for x in threads}
        apply = [x for x in threads if x["thread"] == "rabia-apply"]
        if (len(nodes) != 3 or len(apply) != 3 or
                {x["node"] for x in apply} != nodes or len(covers) != 3 or
                {x["node"] for x in covers} != nodes or
                any(int(x["omitted_threads"]) != 0 for x in covers)):
            raise ValueError(f"incomplete profile: {path}")
        cpus = [float(x["cpu_pct"]) for x in threads]
        max_apply = max(float(x["cpu_pct"]) for x in apply)
        rate = float(row["ops_per_second"])
        if rate <= 0 or not math.isfinite(rate) or any(
                not math.isfinite(x) or x < 0 for x in cpus):
            raise ValueError(f"invalid CPU evidence: {path}")
        logs = sorted(path.parent.glob("node-*-server.log"))
        if len(logs) != 3:
            raise ValueError(f"missing server logs: {path}")
        final_counts = []
        peak_peer = peak_client = 0
        for log in logs:
            raw = log.read_text(errors="replace")
            if ("EXPERIMENT application_backend=v16-ordered-point" not in raw or
                    "EXPERIMENT v16_sample_every=0 v16_pool_snapshot=0" not in raw):
                raise ValueError(f"backend or sampling mismatch: {log}")
            samples = [dict(re.findall(r"(\w+)=(\S+)", line))
                       for line in raw.splitlines() if line.startswith("rabia_stats ")]
            if not samples:
                raise ValueError(f"missing replica counters: {log}")
            final_counts.append(tuple(int(samples[-1][k]) for k in ("executed", "applied")))
            peak_peer = max(peak_peer, *(int(s["retained_peer_charged_bytes"]) for s in samples))
            peak_client = max(peak_client, *(int(s["retained_client_charged_bytes"]) for s in samples))
        flags = [k for k in ZERO_FIELDS if int(row[k]) != 0]
        if len(set(final_counts)) != 1:
            flags.append("final_replica_count_mismatch")
        if peak_peer > suite["retained_peer_bytes"] or peak_client > suite["retained_client_bytes"]:
            flags.append("sampled_retention_over_limit")
        row.update(max_apply_cpu_pct=max_apply,
                   busiest_apply_ns_per_op=max_apply * 1e7 / rate,
                   server_cpu_us_per_op=sum(cpus) * 1e4 / rate,
                   delivery=rate / case["offered_ops_s"],
                   max_sampled_peer_charge=peak_peer,
                   max_sampled_client_charge=peak_client,
                   evidence_flags=";".join(flags),
                   final_counts=json.dumps(final_counts))
        rows.append(row)
    if sorted(x["offered_ops_s"] for x in rows) != sorted(suite["offered_ops_s"]):
        raise ValueError(f"missing or duplicate offered rates: {output}")
    return rows


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--headline-reps", type=int, default=5)
    p.add_argument("--stage", choices=STAGES, action="append",
                   help="repeatable; default all, in fixed priority order")
    p.add_argument("--dry-run", action="store_true", help="plan only; no SSH, build or deployment")
    p.add_argument("--out", type=Path)
    p.add_argument("--candidate", default=CANDIDATE, help="exact subsequent candidate revision")
    p.add_argument("--baseline", default=BASE, help="matched capacity/control baseline revision")
    args = p.parse_args()
    if not 1 <= args.reps <= args.headline_reps <= 10:
        p.error("require 1 <= reps <= headline-reps <= 10")
    repo = Path(git(Path.cwd(), "rev-parse", "--show-toplevel"))
    if git(repo, "diff", "HEAD", "--name-only"):
        p.error("controller checkout has modified tracked files")
    candidate = git(repo, "rev-parse", "--verify", args.candidate + "^{commit}")
    baseline = git(repo, "rev-parse", "--verify", args.baseline + "^{commit}")
    arms = ARMS if (baseline, candidate) == (BASE, CANDIDATE) else (
        ("baseline", baseline), ("candidate", candidate))
    for sha in (baseline, STORAGE, candidate):
        git(repo, "cat-file", "-e", sha + "^{commit}")
    def load_suite(name):
        return json.loads(git(repo, "show", candidate + ":experiments/suites/" + name))
    c = load_suite("v16-point-capacity-c.json")
    d = load_suite("v16-point-capacity-d.json")
    stages = tuple(s for s in STAGES if not args.stage or s in args.stage)
    cases = [x for x in plan_cases(c, d, args.reps, args.headline_reps, arms) if x[0] in stages]
    # All high-rate deployments use the original 5s duration/1GiB bounds.
    for _, _, _, _, _, suite in cases:
        if suite["duration_seconds"] != 5 or suite["repetitions"] != 1:
            raise ValueError("unexpected retention exposure")
    history_runs = (5 * args.headline_reps if "headline" in stages else 0)
    history_runs += (5 * args.reps * len(HISTORY) if "history" in stages else 0)
    kernel_runs = len(KERNEL_SHAPES) * 3 * 2 * 2 if "kernel" in stages else 0
    print("STAGES", stages, flush=True)
    print("DISTRIBUTED TRIALS", sum(len(x[-1]["offered_ops_s"]) for x in cases) + history_runs,
          "KERNEL INVOCATIONS", kernel_runs, flush=True)
    for stage, label, rep, arm, sha, suite in cases:
        print(stage, label, rep + 1, arm, sha, suite["offered_ops_s"], flush=True)
    if args.dry_run:
        return 0
    (repo / "results").mkdir(exist_ok=True)
    root = (args.out or Path(tempfile.mkdtemp(prefix="v16b-2c6-", dir=repo / "results"))).resolve()
    if args.out:
        if root.with_name(root.name + ".tar.gz").exists():
            raise ValueError("output archive already exists")
        root.mkdir(parents=True, exist_ok=False)
    dump(root / "plan.json", {"driver_commit": git(repo, "rev-parse", "HEAD"),
         "stages": stages, "reps": args.reps, "headline_reps": args.headline_reps,
         "cases": cases, "kernel_shapes": KERNEL_SHAPES,
         "history_workloads": HISTORY, "candidate": candidate, "baseline": baseline})
    shutil.copy2(Path(__file__), root / "driver.py")
    rows, flags = [], []
    scratch = Path(tempfile.mkdtemp(prefix="rabia-2c6-worktrees-"))
    worktrees = {}
    failure = None
    def checkout(sha):
        if sha not in worktrees:
            path = scratch / sha[:12]
            git(repo, "worktree", "add", "--detach", str(path), sha)
            worktrees[sha] = path
        return worktrees[sha]
    def history(stage, workloads, reps):
        log = root / (stage + ".log")
        cmd = [sys.executable, "-B", "-u", "experiments/v16_d_repeat.py",
               "--candidate", candidate, "--reps", str(reps),
               "--operation-mix-controls"]
        for workload in workloads:
            cmd += ["--workload", workload]
        try:
            run_logged(cmd, repo, log)
        finally:
            # Existing driver writes a self-contained archive even on a
            # trial failure, when the collection barrier was reached.
            for line in log.read_text().splitlines():
                if line.startswith("ARCHIVE "):
                    archive = Path(line.removeprefix("ARCHIVE ").strip())
                    if archive.is_file():
                        shutil.copy2(archive, root / (stage + ".tar.gz"))
                        break
    def distributed(stage):
        for st, label, rep, arm, sha, suite in cases:
            if st != stage:
                continue
            path = checkout(sha)
            dest = root / stage / label / f"r{rep+1:02d}" / arm
            dest.mkdir(parents=True)
            dump(dest / "suite.json", suite)
            cmd = [sys.executable, "-B", "-u", "experiments/run.py",
                   "--replicas", "3", "--suite", str(dest / "suite.json"),
                   "--out", str(dest / "run")]
            run_logged(cmd + ["--dry-run"], path, dest / "dry-run.log")
            topology = json.loads((path / "experiments/topologies/apt5_three.json").read_text())
            remote, nodes = controller_for(topology)
            require_space(remote, nodes, dest)
            run_logged(cmd, path, dest / "run.log")
            for row in audit(dest / "run", sha, suite):
                row.update(stage=stage, workload=label, outer_repeat=rep+1,
                           arm=arm, commit=sha, evidence_path=str(dest.relative_to(root)))
                rows.append(row)
                if row["evidence_flags"]:
                    flags.append(row["evidence_flags"])
                print("RESULT", arm, label, row["offered_ops_s"], row["ops_per_second"],
                      row["p99_ms"], row["busiest_apply_ns_per_op"], row["evidence_flags"], flush=True)
            # Persist progress after each successful deployment.
            write_rows()
            cleanup_pinned(dest / "run", sha, len(suite["offered_ops_s"]))
    def write_rows():
        if rows:
            with (root / "combined.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for x in rows for k in x)))
                writer.writeheader()
                writer.writerows(rows)
    def kernel():
        cargo = Path.home() / ".cargo/bin/cargo"
        if not cargo.is_file():
            raise RuntimeError("missing pinned Cargo; use existing CloudLab setup, not apt")
        out = root / "kernel"
        out.mkdir()
        for index, (keys, size) in enumerate(KERNEL_SHAPES):
            for reverse in (0, 1):
                for mix in (0, 50, 100):
                    for arm, sha in order((("5d2", STORAGE), ("candidate", candidate)), reverse, index):
                        env = {"RABIA_INLINE_DIAG_KEYS": str(keys),
                               "RABIA_INLINE_DIAG_VALUE_BYTES": str(size),
                               "RABIA_INLINE_DIAG_BLOCKS": "2048" if size >= 256 else "8192",
                               "RABIA_INLINE_DIAG_WRITE_PCT": str(mix),
                               "RABIA_INLINE_DIAG_REVERSE": str(reverse)}
                        log = out / f"k{keys}-v{size}-w{mix}-rev{reverse}-{arm}.log"
                        run_logged([str(cargo), "+1.99.1", "test", "--locked", "--release",
                                    "--lib", "inline_value_kernel_diagnostic", "--", "--ignored",
                                    "--nocapture"], checkout(sha), log, env)
                        matches = re.findall(r"^inline_kernel .*inline=(true|false) ops=(\d+) elapsed_ns_per_op=([\d.]+)",
                                             log.read_text(), re.M)
                        if (len(matches) != 2 or {m[0] for m in matches} != {"true", "false"} or
                                any(int(m[1]) != int(env["RABIA_INLINE_DIAG_BLOCKS"]) * 128 for m in matches)):
                            raise ValueError(f"missing kernel evidence: {log}")
    print("RESULT ROOT", root, flush=True)
    try:
        for stage in stages:
            if stage == "headline":
                history(stage, ("binary-8b-1.3m",), args.headline_reps)
            elif stage == "history":
                history(stage, HISTORY, args.reps)
            elif stage == "kernel":
                kernel()
            else:
                distributed(stage)
    except (Exception, KeyboardInterrupt) as exc:
        failure = repr(exc)
        print("STOPPED", failure, flush=True)
    finally:
        write_rows()
        for path in worktrees.values():
            # Only our own disposable worktrees; raw evidence is outside them.
            try:
                git(repo, "worktree", "remove", "--force", str(path))
            except subprocess.CalledProcessError as exc:
                failure = failure or repr(exc)
        if scratch.exists() and not any(scratch.iterdir()):
            scratch.rmdir()
        dump(root / "completion.json", {"failure": failure, "evidence_flags": flags,
             "distributed_rows": len(rows), "expected_distributed_rows": sum(len(x[-1]["offered_ops_s"]) for x in cases)})
        archive = root.with_name(root.name + ".tar.gz")
        # Individual run.py archives duplicate the raw run directories;
        # retain the original raw trees and the historical driver archives.
        with tarfile.open(archive, "w:gz") as tar:
            def include(info):
                if info.name.endswith("/run.tar.gz"):
                    return None
                return info
            tar.add(root, arcname=root.name, filter=include)
        print("ARCHIVE", archive, "\nSHA256", digest(archive), flush=True)
    return int(bool(failure or flags))


if __name__ == "__main__":
    raise SystemExit(main())
