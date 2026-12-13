"""Merge latency histograms, not per-client percentile estimates."""
from __future__ import annotations
import collections
import math
import re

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
        h = {int(k): v for k, v in r["histogram"].items()}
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
    return max((int(x) for x in re.findall(r"outbound queue drops \(cumulative\): (\d+)", log)), default=0)
