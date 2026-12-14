"""Merge latency histograms, not per-client percentile estimates."""
from __future__ import annotations
import collections
import math
import re

_COUNTS = ("node", "clients", "measurement_seconds", "errors", "bin_ns", "completed",
           "reads", "writes", "late", "start_late_ns", "scheduled_measurement_ns", "drain_ns")

def percentile(hist, q, bin_ns):
    total = sum(hist.values())
    if not total:
        raise ValueError("no latency samples")
    target = math.ceil(total * q)
    seen = 0
    for bucket, count in sorted(hist.items()):
        seen += count
        if seen >= target:
            return (bucket + 1) * bin_ns / 1e6
    raise AssertionError("histogram accounting")

def summarize(case, records, expected, trial_id):
    for r in records:
        if any(type(r.get(k)) is not int or r[k] < 0 for k in _COUNTS):
            raise ValueError(f"invalid client counters: node {r.get('node')}")
        cpu = r.get("process_cpu_seconds")
        if type(cpu) not in (int, float) or not math.isfinite(cpu) or cpu < 0:
            raise ValueError(f"invalid client CPU time: node {r['node']}")
    if len(records) != len(expected) or {r["node"] for r in records} != set(expected):
        raise ValueError("missing or duplicate client result")
    hist = collections.Counter()
    rates = []
    for r in records:
        if (r["trial_id"] != trial_id or r["clients"] != expected[r["node"]]
                or r["measurement_seconds"] != case["duration_seconds"]
                or r["errors"] != 0 or r["bin_ns"] != 10000
                or r["completed"] <= 0 or r["completed"] != r["reads"] + r["writes"]
                or not 0 <= r["start_late_ns"] <= 100_000_000):
            raise ValueError(f"invalid client result: node {r['node']}")
        h = {}
        for k, v in r["histogram"].items():
            bucket = int(k)
            if str(bucket) != str(k) or bucket in h:
                raise ValueError("invalid latency bucket")
            h[bucket] = v
        if any(k < 0 or type(v) is not int or v <= 0 for k, v in h.items()) or sum(h.values()) != r["completed"]:
            raise ValueError("latency accounting")
        hist.update(h)
        rates.append(r["completed"] / r["measurement_seconds"])
    if len({r["scheduled_measurement_ns"] for r in records}) != 1:
        raise ValueError("different scheduled measurement windows")
    return dict(**case, status="OK", completed=sum(hist.values()), ops_per_second=sum(rates),
                p50_ms=percentile(hist,.50,10000), p95_ms=percentile(hist,.95,10000),
                p99_ms=percentile(hist,.99,10000), late=sum(r["late"] for r in records),
                reads=sum(r["reads"] for r in records), writes=sum(r["writes"] for r in records),
                min_client_ops_s=min(rates), max_client_ops_s=max(rates),
                max_client_cpu_seconds=max(r["process_cpu_seconds"] for r in records),
                max_start_late_ms=max(r["start_late_ns"] for r in records)/1e6,
                max_drain_ms=max(r["drain_ns"] for r in records)/1e6)

def protocol_samples(log):
    return [{k:int(v) for k,v in re.findall(r"(\w+)=(\d+)", line)}
            for line in log.splitlines() if line.startswith("rabia_stats ")]

def queue_drops(log):
    # Changes may be reported between stats lines. Absence is not evidence of zero.
    counts = re.findall(r"outbound queue drops \(cumulative\): (\d+)", log)
    counts += re.findall(r"^rabia_stats .*\boutbound_drops=(\d+)\b", log, re.MULTILINE)
    return max(map(int, counts), default=None)


def replica_summary(replicas, samples, drops):
    """Keep protocol evidence even when a client result fails validation."""
    summary = {}
    if all(drops.get(n) is not None for n in replicas):
        summary["reported_drops"] = sum(drops[n] for n in replicas)
    last = {s["node"]: s for s in samples}
    for field, aggregate in (
        ("ingress_waits", sum), ("outbound_drops", sum), ("catchup_requests", sum),
        ("catchup_decisions", sum), ("future_buffered", max),
        ("applied", lambda values: max(values) - min(values)),
    ):
        if all(field in last.get(n, {}) for n in replicas):
            name = {"future_buffered": "max_future", "applied": "applied_spread"}.get(field, field)
            summary["sampled_" + name] = aggregate([last[n][field] for n in replicas])

    # Replicated work is counted once. Leave undefined ratios blank.
    r0 = last.get(replicas[0], {})
    for field in ("installed", "peak_buffered", "merged", "applied"):
        if field in r0:
            name = "slots" if field == "installed" else field
            summary["sampled_r0_" + name] = r0[field]
    for name, numerator, denominator, scale in (
        ("empty_pct", "empty", "installed", 100),
        ("mean_batch", "batch_entries", "nonempty", 1),
        ("local_fast_pct", "local_fast", "local_decisions", 100),
    ):
        if numerator in r0 and r0.get(denominator):
            summary["sampled_r0_" + name] = scale * r0[numerator] / r0[denominator]
    return summary
