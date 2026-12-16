"""Human-readable results and atomic publication of a collected sweep."""
from __future__ import annotations

import hashlib
import os
import re
import shlex
import tarfile
import tempfile


def case_label(case):
    label = " ".join(f"{label}={case.get(key, '?')}" for label, key in (
        ("replicas", "replicas"), ("lanes", "pipeline_lanes"), ("workers", "consensus_workers"),
        ("batch", "consensus_batch"), ("group", "transport_batch"), ("clients", "total_clients"),
        ("batch_wait_us", "batch_wait_us"), ("offered_ops_s", "offered_ops_s"),
        ("batch_spreader", "batch_spreader"), ("idle_grace_us", "idle_grace_us"),
        ("idle_proposals", "idle_proposals"), ("repeat", "repeat"),
    ))
    if "weak_mvc_all" in case:
        label += f" weak_mvc_all={case['weak_mvc_all']} recovery_interval_ms={case['recovery_interval_ms']}"
    return label


def _table(headers, data):
    rows = [headers, *data]
    widths = [max(map(len, column)) for column in zip(*rows, strict=True)]
    gap = "  " if sum(widths) + 2 * (len(widths) - 1) <= 80 else " "
    return [gap.join(cell.rjust(width) for cell, width in zip(row, widths)) for row in rows]


def print_summary(rows, selected):
    """Print the same report we keep in the archive. Runs follow CSV row order."""
    passed = sum(row["status"] == "OK" for row in rows)
    lines = [f"RESULTS   {passed}/{len(rows)} attempted trials passed"
             f"   |   {len(rows) - passed} failed   |   {selected - len(rows)} skipped"]

    # Lift fixed settings out of the table, but never hide a sweep dimension.
    fixed = []
    columns = [("Replicas", "replicas"), ("Lanes", "pipeline_lanes"), ("Batch", "consensus_batch")]
    show_idle_mode = any(row.get("idle_proposals") == 0 for row in rows)
    if show_idle_mode:
        columns.append(("Idle on", "idle_proposals"))
    for label, field in (("Wait µs", "batch_wait_us"), ("Clients", "total_clients"), ("Group", "transport_batch"),
                         ("Workers", "consensus_workers"), ("Gen cores/host", "client_cores"), ("Queue", "queue_capacity"),
                         ("Spreader", "batch_spreader"), ("Grace µs", "idle_grace_us"),
                         ("All n", "weak_mvc_all"), ("Recovery ms", "recovery_interval_ms"), ("Repeat", "repeat")):
        values = {row.get(field) for row in rows}
        if len(values) > 1:
            columns.append((label, field))
        elif values and None not in values and field != "repeat":
            fixed.append(f"{label} {values.pop():,}")
    if fixed:
        lines.append("   |   ".join(fixed))

    def number(row, key, digits=0):
        value = row.get(key)
        if value is None:
            return "-"
        if isinstance(value, int) and not digits:
            return f"{value:,}"
        return f"{value:,.{digits}f}"

    lines += ["", "Client results   |   Pooled latency and maximum drain in ms"]
    lines += _table(
        ["Run", *(label for label, _ in columns), "Status", "ops/s", "p50", "p95", "p99", "Drain", "Late"],
        ([str(i), *(number(row, key) for _, key in columns), row["status"],
          number(row, "ops_per_second", 2), number(row, "p50_ms", 2), number(row, "p95_ms", 2),
          number(row, "p99_ms", 2), number(row, "max_drain_ms", 1), number(row, "late")]
         for i, row in enumerate(rows, 1)),
    )
    if any("sent_wire_bytes_s" in row for row in rows):
        lines += ["", "Client traffic   |   Framed bytes/s and pooled p99.9 in ms"]
        lines += _table(
            ["Run", "Protocol", "Request B/s", "Response B/s", "p99.9"],
            ([str(i), row.get("client_protocol", "scalar"), number(row, "sent_wire_bytes_s", 1),
              number(row, "received_wire_bytes_s", 1), number(row, "p999_ms", 2)]
             for i, row in enumerate(rows, 1)),
        )
    if any(row.get("offered_ops_s", 0) for row in rows):
        lines += ["", "Load delivery   |   Offered, sent and rejected rates in ops/s"]
        lines += _table(
            ["Run", "Offered", "Sent", "Rejected", "Unsent", "Unknown", "Max send lag ms"],
            ([str(i), number(row, "offered_ops_s"), number(row, "sent_ops_s", 1),
              number(row, "rejected_ops_s", 1), number(row, "unsent"), number(row, "unknown"),
              number(row, "max_dispatch_lag_ms", 2)]
             for i, row in enumerate(rows, 1)),
        )
        lines.append("Retries are disabled. Unknown outcomes include timed-out sent requests.")
        lines += ["", "Load generator   |   Misses are operation counts"]
        lines += _table(
            ["Run", "Sent groups/s", "Pool missed", "Pacing missed", "Pre-send failed", "Max core CPU %"],
            ([str(i), number(row, "sent_groups_s", 1), number(row, "pool_missed"),
              number(row, "pacing_missed"), number(row, "pre_send_failed"),
              f"{100 * row['max_client_worker_cpu_seconds'] / row['duration_seconds']:.1f}"
              if row.get("offered_ops_s") and "max_client_worker_cpu_seconds" in row else "-"]
             for i, row in enumerate(rows, 1)),
        )
        lines.append("Core CPU is the busiest generator process, including drain, divided by the window.")
    if any(not row.get("offered_ops_s", 0) and row.get("rejected", 0) for row in rows):
        lines += ["", "Closed-loop rejection totals"]
        lines += _table(
            ["Run", "Rejected ops"],
            ([str(i), number(row, "rejected")] for i, row in enumerate(rows, 1)
             if not row.get("offered_ops_s", 0)),
        )
    lines += ["", "Replica diagnostics   |   Last available samples"]
    lines += _table(
        ["Run", "Drops", "Ingress waits", "Catch-up reqs", "Catch-up slots", "Buffered", "Spread"],
        ([str(i), number(row, "reported_drops"), number(row, "sampled_ingress_waits"),
          number(row, "sampled_catchup_requests"), number(row, "sampled_catchup_decisions"),
          number(row, "sampled_max_future"), number(row, "sampled_applied_spread")]
         for i, row in enumerate(rows, 1)),
    )
    lines += [
        "Drops, waits and catch-up traffic are cumulative across replicas.",
        "Buffered is the largest count of future decisions at one replica.",
        "Spread is the difference between highest and lowest applied slot counts.",
        "Samples are asynchronous. A dash means unavailable.",
    ]
    if any("sampled_outbound_count_drops" in row for row in rows):
        lines += ["", "Queue and recovery pressure   |   Last available samples"]
        fields = ("outbound_count_drops", "outbound_byte_drops", "outbound_peak_bytes",
                  "future_consensus_count_drops", "future_consensus_byte_drops",
                  "catchup_pages", "catchup_bytes", "retained_peer_refusals")
        lines += _table(
            ["Run", "Count drops", "Byte drops", "Max peer bytes", "Future count", "Future bytes",
             "Catch-up pages", "Catch-up bytes", "Peer pool refusals"],
            ([str(i), *(number(row, "sampled_" + k) for k in fields)]
             for i, row in enumerate(rows, 1)),
        )
    if any("sampled_decision_decode_skips" in row for row in rows):
        lines += ["", "Batch projection   |   Last cumulative totals across replicas"]
        lines += _table(
            ["Run", "Decoded batches", "Cached projections", "Exact installed decision skips"],
            ([str(i), number(row, "sampled_batch_decodes"),
              number(row, "sampled_batch_decode_reuses"),
              number(row, "sampled_decision_decode_skips")]
             for i, row in enumerate(rows, 1)),
        )
    if any("sampled_future_consensus_received" in row for row in rows):
        lines += ["", "Future consensus   |   Last cumulative totals, peak sampled at one replica"]
        lines += _table(
            ["Run", "Received", "Retained", "Duplicates", "Dropped", "Replayed", "Superseded", "Peak buffered"],
            ([str(i), *(number(row, "sampled_future_consensus_" + field)
                       for field in ("received", "retained", "duplicates", "dropped", "replayed", "superseded")),
              number(row, "sampled_peak_future_consensus_buffered")]
             for i, row in enumerate(rows, 1)),
        )
    if any("sampled_reserved_ops" in row for row in rows):
        lines += ["", "Admission and batch formation   |   Sampled backlog peaks and cumulative batch statistics"]
        lines += _table(
            ["Run", "Peak reserved", "Peak pending", "Peak apply lag", "Mean batch", "Full %", "Mean oldest ms"],
            ([str(i), number(row, "sampled_peak_reserved_ops"), number(row, "sampled_peak_pending_batches"),
              number(row, "sampled_peak_apply_lag"),
              number(row, "sampled_batch_size", 2), number(row, "sampled_full_batch_pct", 1),
              number(row, "sampled_batch_oldest_ms", 3)] for i, row in enumerate(rows, 1)),
        )
    if any(row.get("batch_spreader") for row in rows):
        lines += ["", "Batch spreader   |   Replica 0 empty share, peak staged at one replica, and cumulative totals"]
        lines += _table(
            ["Run", "Empty %", "Peak staged", "ACKs counted", "Released", "Fetches"],
            ([str(i), number(row, "sampled_r0_empty_pct", 2), number(row, "sampled_peak_staged_batches"),
              number(row, "sampled_spreader_acks"), number(row, "sampled_spreader_released"),
              number(row, "sampled_spreader_fetches")]
             for i, row in enumerate(rows, 1)),
        )
    if any(row.get("idle_grace_us") for row in rows):
        lines += ["", "Idle grace   |   Cumulative outcomes and mean timing per resolved wait"]
        lines += _table(
            ["Run", "Started", "Real", "Early real", "Idle", "Learned", "Wait µs", "Overrun µs"],
            ([str(i), *(number(row, "sampled_idle_grace_" + field)
                       for field in ("started", "ready", "early_ready", "expired", "learned")),
              number(row, "sampled_idle_grace_wait_us", 1), number(row, "sampled_idle_grace_overrun_us", 1)]
             for i, row in enumerate(rows, 1)),
        )
    if show_idle_mode:
        lines += ["", "Slot progress   |   Replica 0 cumulative decisions and last sampled merge position"]
        lines += _table(
            ["Run", "Idle %", "MVC empty %", "Merged", "Demand gap", "Peak buffered"],
            ([str(i), number(row, "sampled_r0_idle_pct", 2), number(row, "sampled_r0_mvc_empty_pct", 2),
              number(row, "sampled_r0_merged"), number(row, "sampled_r0_demand_gap"),
              number(row, "sampled_r0_peak_buffered")] for i, row in enumerate(rows, 1)),
        )
    for i, row in enumerate(rows, 1):
        if row["status"] != "OK":
            reason = " ".join((row.get("error") or "unknown error").split())
            if len(reason) > 120:
                reason = reason[:100] + "... see manifest.json"
            lines.append(f"FAILED run {i}   {reason}")
    report = "\n".join(lines) + "\n"
    print("\n" + report, end="", flush=True)
    return report


def archive_path(output):
    archive = output.with_name(output.name + ".tar.gz")
    if os.path.lexists(archive):
        raise FileExistsError(f"Archive already exists at {archive}")
    return archive


def archive_results(output, remote, controller):
    """Publish only the finalized controller tree, then print a local download command."""
    output = output.resolve(strict=True)
    archive = archive_path(output)
    with tempfile.NamedTemporaryFile(dir=output.parent, prefix=".rabia-") as f:
        with tarfile.open(fileobj=f, mode="w:gz", compresslevel=6) as tar:
            tar.add(output, arcname=output.name)
        f.seek(0)
        digest = hashlib.file_digest(f, "sha256").hexdigest()
        # The early check is for convenience. link also protects against a race.
        os.link(f.name, archive)
    print(f"\nARCHIVE  {archive} ({archive.stat().st_size:,} bytes)")
    print(f"SHA-256  {digest}")
    # Modern scp expands remote patterns even after the local shell has unquoted
    # its arguments. Escape the SFTP glob first, then quote the local command.
    path = re.sub(r"([\\*?\[])", r"\\\1", str(archive))
    target = f"{remote.user}@{controller.ssh_host}:{path}"
    print("Run on your local machine to download the archive")
    print(shlex.join(["scp", target, "."]), flush=True)
    return archive
