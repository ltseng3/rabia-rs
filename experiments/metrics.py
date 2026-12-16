"""Merge latency histograms, not per-client percentile estimates."""
from __future__ import annotations
import collections
import math
import re

_COUNTS = ("node", "clients", "measurement_seconds", "errors", "bin_ns", "completed",
           "reads", "writes", "late", "start_late_ns", "scheduled_measurement_ns", "drain_ns")

CLIENT_BYTE_FIELDS = ("sent_wire_bytes_s", "received_wire_bytes_s", "p999_ms")
BYTE_DIAGNOSTICS = {
    "outbound_count_drops": sum, "outbound_byte_drops": sum,
    "outbound_live_bytes": sum, "outbound_peak_bytes": max,
    "outbound_live_messages": sum, "outbound_peak_messages": max,
    "future_consensus_bytes": max, "future_consensus_count_drops": sum,
    "future_consensus_byte_drops": sum, "future_consensus_slot_drops": sum,
    "catchup_pages": sum, "catchup_bytes": sum, "retained_client_refusals": sum,
    "retained_peer_refusals": sum, "retained_client_charged_bytes": max,
    "retained_peer_charged_bytes": max, "binary_submitted_body_bytes": sum,
    "binary_submitted_batches": sum, "binary_combined_batches": sum,
    "binary_merge_fallbacks": sum,
}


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

def host_offer_rate(case, offset, count):
    rate = case.get("offered_ops_s", 0)
    total = case.get("total_clients", 1)
    return rate * (offset + count) // total - rate * offset // total


def summarize(case, records, expected, trial_id):
    for r in records:
        if any(type(r.get(k)) is not int or r[k] < 0 for k in _COUNTS):
            raise ValueError(f"invalid client counters: node {r.get('node')}")
        for cpu in (r.get("process_cpu_seconds"), r.get("max_worker_cpu_seconds", 0)):
            if type(cpu) not in (int, float) or not math.isfinite(cpu) or cpu < 0:
                raise ValueError(f"invalid client CPU time: node {r['node']}")
    records_by_node = {r["node"]: r for r in records}
    if len(records) != len(expected) or records_by_node.keys() != expected.keys():
        raise ValueError("missing or duplicate client result")
    hist = collections.Counter()
    rates = []
    offered = case.get("offered_ops_s", 0)
    offset = 0
    for node, clients in expected.items():
        # Assign load in the same order as the controller's client plan.
        row = records_by_node[node]
        rejected = row.get("rejected", 0)
        if type(rejected) is not int or rejected < 0:
            raise ValueError(f"invalid rejection count: node {node}")
        if offered:
            fields = ("scheduled", "sent", "unsent", "unknown", "rejected", "max_dispatch_lag_ns",
                      "sent_groups", "pool_missed", "pacing_missed", "pre_send_failed")
            if any(type(row.get(k)) is not int or row[k] < 0 for k in fields):
                raise ValueError(f"invalid open-loop counters: node {node}")
            if (row["scheduled"] != host_offer_rate(case, offset, clients) * case["duration_seconds"]
                    or row["sent"] + row["unsent"] != row["scheduled"]
                    or row["pool_missed"] + row["pacing_missed"] + row["pre_send_failed"] != row["unsent"]
                    or not row["sent_groups"] <= row["sent"] <= row["sent_groups"] * case.get("transport_batch", 1)
                    or row["completed"] + row["late"] + row["rejected"] + row["unknown"] != row["sent"]):
                raise ValueError(f"open-loop operation accounting: node {node}")
        offset += clients
    for r in records:
        if (r["trial_id"] != trial_id or r["clients"] != expected[r["node"]]
                or r["measurement_seconds"] != case["duration_seconds"]
                or r["errors"] != 0 or r["bin_ns"] != 10000
                or (r["completed"] == 0 and not offered and r.get("rejected", 0) == 0)
                or r["completed"] != r["reads"] + r["writes"]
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
    summary = dict(**case, status="OK", completed=sum(hist.values()), ops_per_second=sum(rates),
                p50_ms=percentile(hist,.50,10000) if hist else None,
                p95_ms=percentile(hist,.95,10000) if hist else None,
                p99_ms=percentile(hist,.99,10000) if hist else None, late=sum(r["late"] for r in records),
                reads=sum(r["reads"] for r in records), writes=sum(r["writes"] for r in records),
                min_client_ops_s=min(rates), max_client_ops_s=max(rates),
                max_client_cpu_seconds=max(r["process_cpu_seconds"] for r in records),
                max_client_worker_cpu_seconds=max(r.get("max_worker_cpu_seconds", r["process_cpu_seconds"])
                                                  for r in records),
                max_start_late_ms=max(r["start_late_ns"] for r in records)/1e6,
                max_drain_ms=max(r["drain_ns"] for r in records)/1e6)
    summary["rejected"] = sum(r.get("rejected", 0) for r in records)
    if offered:
        duration = case["duration_seconds"]
        for field in ("scheduled", "sent", "rejected"):
            summary[field + "_ops_s"] = sum(r[field] for r in records) / duration
        summary["sent_groups_s"] = sum(r["sent_groups"] for r in records) / duration
        for field in ("unsent", "unknown", "pool_missed", "pacing_missed", "pre_send_failed"):
            summary[field] = sum(r[field] for r in records)
        summary["max_dispatch_lag_ms"] = max(r["max_dispatch_lag_ns"] for r in records) / 1e6
    summary["p999_ms"] = percentile(hist, .999, 10000) if hist else None
    for field in ("sent_wire_bytes", "received_wire_bytes"):
        if any(field in r for r in records):
            if any(type(r.get(field)) is not int or r[field] < 0 for r in records):
                raise ValueError(f"invalid {field} counter")
            summary[field + "_s"] = sum(r[field] for r in records) / case["duration_seconds"]
    return summary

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
        *BYTE_DIAGNOSTICS.items(),
        ("ingress_waits", sum), ("outbound_drops", sum), ("catchup_requests", sum),
        ("catchup_decisions", sum), ("future_buffered", max),
        ("batch_decodes", sum), ("batch_decode_reuses", sum), ("decision_decode_skips", sum),
        ("future_consensus_received", sum),
        ("future_consensus_retained", sum),
        ("future_consensus_duplicates", sum),
        ("future_consensus_dropped", sum),
        ("future_consensus_replayed", sum),
        ("future_consensus_superseded", sum),
        ("spreader_acks", sum), ("spreader_released", sum), ("spreader_fetches", sum),
        ("idle_grace_started", sum), ("idle_grace_ready", sum), ("idle_grace_early_ready", sum),
        ("idle_grace_expired", sum), ("idle_grace_learned", sum),
        ("applied", lambda values: max(values) - min(values)),
    ):
        if all(field in last.get(n, {}) for n in replicas):
            name = {"future_buffered": "max_future", "applied": "applied_spread"}.get(field, field)
            summary["sampled_" + name] = aggregate([last[n][field] for n in replicas])

    outcomes = ("sampled_idle_grace_ready", "sampled_idle_grace_expired", "sampled_idle_grace_learned")
    if all(k in summary for k in outcomes):
        resolved = sum(summary[k] for k in outcomes)
        for counter in ("wait", "overrun"):
            field = f"idle_grace_{counter}_ns"
            if resolved and all(field in last.get(n, {}) for n in replicas):
                summary[f"sampled_idle_grace_{counter}_us"] = sum(last[n][field] for n in replicas) / resolved / 1000

    for field in ("reserved_ops", "pending_batches", "staged_batches", "future_consensus_buffered"):
        if all(field in last.get(n, {}) for n in replicas):
            summary["sampled_" + field] = max(last[n][field] for n in replicas)
            summary["sampled_peak_" + field] = max(s[field] for s in samples if field in s)
    if all({"merged", "applied"} <= last.get(n, {}).keys() for n in replicas):
        summary["sampled_apply_lag"] = max(max(0, last[n]["merged"] - last[n]["applied"]) for n in replicas)
    if "sampled_apply_lag" in summary:
        summary["sampled_peak_apply_lag"] = max(max(0, s["merged"] - s["applied"])
                                               for s in samples if {"merged", "applied"} <= s.keys())
    batch_fields = {"submitted_batches", "submitted_ops", "full_batches", "batch_oldest_ns"}
    if all(batch_fields <= last.get(n, {}).keys() for n in replicas):
        batches = sum(last[n]["submitted_batches"] for n in replicas)
        if batches:
            summary["sampled_batch_size"] = sum(last[n]["submitted_ops"] for n in replicas) / batches
            summary["sampled_batch_oldest_ms"] = sum(last[n]["batch_oldest_ns"] for n in replicas) / batches / 1e6
            summary["sampled_full_batch_pct"] = 100 * sum(last[n]["full_batches"] for n in replicas) / batches

    # Replicated work is counted once. Leave undefined ratios blank.
    r0 = last.get(replicas[0], {})
    for field in ("installed", "peak_buffered", "merged", "applied"):
        if field in r0:
            name = "slots" if field == "installed" else field
            summary["sampled_r0_" + name] = r0[field]
    for name, numerator, denominator, scale in (
        ("empty_pct", "empty", "installed", 100),
        ("idle_pct", "idle", "installed", 100),
        ("mean_batch", "batch_entries", "nonempty", 1),
        ("local_fast_pct", "local_fast", "local_decisions", 100),
    ):
        if numerator in r0 and r0.get(denominator):
            summary["sampled_r0_" + name] = scale * r0[numerator] / r0[denominator]
    if {"idle", "empty"} <= r0.keys() and r0.get("installed"):
        summary["sampled_r0_mvc_empty_pct"] = 100 * (r0["empty"] - r0["idle"]) / r0["installed"]
    if {"demand", "merged"} <= r0.keys():
        summary["sampled_r0_demand_gap"] = max(0, r0["demand"] - r0["merged"])
    return summary
