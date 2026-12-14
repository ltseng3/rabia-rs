"""Describe replica profiling coverage, CPU, and queue handoff timing."""
import csv
import json

STAGES = ("ingress", "register", "propose", "decide", "apply", "reply")


def thread_rows(records, begin_ns, duration_ns):
    meta, *body = records
    if (meta["begin_ns"], meta["duration_ns"]) != (begin_ns, duration_ns):
        raise ValueError("thread samples disagree with controller schedule")
    if len(body) < 3 or "sampler_cpu_ns" not in body[-1]:
        raise ValueError("thread samples missing endpoint or sampler CPU")
    first, last = body[0], body[-2]
    offsets = [sample["offset_ns"] for sample in body[:-1]]
    span = offsets[-1] - offsets[0]
    if (offsets[0] < 0 or offsets[0] >= duration_ns or offsets[-1] < duration_ns
            or any(a >= b for a, b in zip(offsets, offsets[1:]))):
        raise ValueError("thread sample offsets do not span the scheduled endpoint")

    def by_identity(sample):
        return {(t["tid"], t["start_ticks"]): t for t in sample["threads"]}

    before, after = by_identity(first), by_identity(last)
    continuous = set(before).intersection(*(by_identity(sample) for sample in body[1:-1]))
    if not any(tid == meta["pid"] for tid, _ in continuous):
        raise ValueError("replica main thread identity changed or was missing")
    rows = []
    for identity in sorted(continuous):
        a, b = before[identity], after[identity]
        ticks = b["cpu_ticks"] - a["cpu_ticks"]
        if ticks < 0:
            raise ValueError("thread CPU counter moved backward")
        delay = None
        if meta["schedstats"] != 0 and "run_delay_ns" in a and "run_delay_ns" in b:
            delta = b["run_delay_ns"] - a["run_delay_ns"]
            if delta < 0:
                raise ValueError("thread runnable delay moved backward")
            if meta["schedstats"] == 1 or delta > 0:
                delay = delta
        rows.append(dict(tid=b["tid"], start_ticks=b["start_ticks"], thread=b["name"],
                         cpu_pct=ticks * 100e9 / (meta["ticks_per_second"] * span),
                         runnable_wait_ms=None if delay is None else delay / 1e6))
    identities = set().union(*(by_identity(sample) for sample in body[:-1]))
    coverage = dict(samples=len(offsets), span_ms=span / 1e6, start_late_ms=offsets[0] / 1e6,
                    end_late_ms=(offsets[-1] - duration_ns) / 1e6,
                    omitted_threads=len(identities - continuous),
                    sampler_cpu_pct=body[-1]["sampler_cpu_ns"] * 100 / span)
    return rows, coverage


def queue_rows(samples, begin_ns, duration_ns):
    window = [s for s in samples if begin_ns <= s.get("profile_unix_ns", 0) < begin_ns + duration_ns]
    if len(window) < 2:
        raise ValueError("fewer than two in-window replica stats samples")
    first, last = window[0], window[-1]
    span = last["profile_unix_ns"] - first["profile_unix_ns"]
    if span <= 0 or any(a["profile_unix_ns"] >= b["profile_unix_ns"] for a, b in zip(window, window[1:])):
        raise ValueError("replica stats clock did not advance")
    rows = []
    for stage in STAGES:
        count_key, ns_key = f"q_{stage}_count", f"q_{stage}_ns"
        # Historical profiles predate the reply dispatcher.
        if stage == "reply" and all(count_key not in s and ns_key not in s for s in window):
            continue
        count = last[count_key] - first[count_key]
        ns = last[ns_key] - first[ns_key]
        if min(count, ns) < 0:
            raise ValueError(f"{stage} handoff counter moved backward")
        rows.append(dict(handoff=stage, observations=count, mean_us=ns / (1000 * count) if count else None))
    peaks = dict(samples=len(window), span_ms=span / 1e6,
                 peak_pending_batches=max(s["pending_batches"] for s in window),
                 peak_apply_lag_slots=max(s["merged"] - s["applied"] for s in window))
    return rows, peaks


def write_csv(path, rows):
    if rows:
        with path.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def collect_profile(result_dir, sources, protocol, begin_ns, duration_ns):
    threads, queues, errors, lines, coverage = [], [], [], [], []
    for node, source in sources.items():
        try:
            if not (source / "profile-complete").exists():
                raise ValueError("sampler did not finish")
            records = [json.loads(line) for line in (source / "profile-threads.jsonl").read_text().splitlines()]
            rows, cpu = thread_rows(records, begin_ns, duration_ns)
            threads.extend(dict(node=node, **r) for r in rows)
            coverage.append(dict(node=node, **cpu))
            order = sorted(rows, key=lambda r: -r["cpu_pct"])
            lines.append(f"Node {node}  CPU {sum(r['cpu_pct'] for r in rows):.1f}% total"
                         f"  |  {cpu['span_ms']:.1f} ms sampled  |  sampler {cpu['sampler_cpu_pct']:.1f}%"
                         f"  |  {cpu['omitted_threads']} transient threads")
            for r in order:
                wait = "-" if r["runnable_wait_ms"] is None else f"{r['runnable_wait_ms']:.1f}"
                lines.append(f"  {r['thread']:<15} {r['tid']:>7}  {r['cpu_pct']:>6.1f}% CPU  {wait:>8} ms runnable wait")
        except (OSError, ValueError, KeyError, TypeError, IndexError, ZeroDivisionError) as exc:
            errors.append(f"node {node} thread profile: {exc}")
        try:
            rows, peaks = queue_rows([s for s in protocol if s["node"] == node], begin_ns, duration_ns)
            queues.extend(dict(node=node, **r, **peaks) for r in rows)
            means = "  ".join(f"{r['handoff']} {r['mean_us']:.1f}" if r["mean_us"] is not None
                              else f"{r['handoff']} -" for r in rows)
            lines.append(f"Node {node}  Mean handoff µs  {means}")
            lines.append(f"  {peaks['samples']} stats samples over {peaks['span_ms']:.0f} ms"
                         f"  |  peak pending {peaks['peak_pending_batches']:,} batches"
                         f"  |  peak apply lag {peaks['peak_apply_lag_slots']:,} slots")
        except (ValueError, KeyError, TypeError) as exc:
            errors.append(f"node {node} queue profile: {exc}")
    write_csv(result_dir / "profile-threads.csv", threads)
    write_csv(result_dir / "profile-coverage.csv", coverage)
    write_csv(result_dir / "profile-queues.csv", queues)
    lines.extend(f"  INCOMPLETE  {error}" for error in errors)
    (result_dir / "profile.txt").write_text("\n".join(lines) + "\n")
    return errors
