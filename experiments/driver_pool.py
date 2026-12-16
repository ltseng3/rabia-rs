"""Run an independent workload process on each assigned client CPU."""
from __future__ import annotations

import asyncio
from collections import Counter
import json
import os
from pathlib import Path
import sys
import tempfile


def split_config(cfg, workers):
    """Partition client IDs and the exact host operation rate."""
    total = cfg["clients"]
    rate = cfg.get("host_offer_rate", 0)
    offset = 0
    for i in range(workers):
        count = total // workers + (i < total % workers)
        end = offset + count
        shard = dict(cfg, clients=count, offset=cfg["offset"] + offset, client_cores=1,
                     host_offer_rate=rate * end // total - rate * offset // total)
        if "targets" in cfg:
            shard["targets"] = cfg["targets"][offset:end]
        yield shard
        offset = end


def merge_rows(rows):
    """Merge disjoint shards with identical clocks and histogram bins."""
    out = {}
    for key in ("node", "trial_id", "measurement_seconds", "scheduled_measurement_ns", "bin_ns"):
        if any(row[key] != rows[0][key] for row in rows):
            raise ValueError(f"client shard mismatch for {key}")
        out[key] = rows[0][key]
    for key in ("clients", "reads", "writes", "late", "rejected", "completed", "errors",
                "process_cpu_seconds", "scheduled", "sent", "sent_groups", "unsent",
                "unknown", "pool_missed", "pacing_missed", "pre_send_failed",
                "sent_wire_bytes", "received_wire_bytes"):
        if key in rows[0]:
            out[key] = sum(row[key] for row in rows)
    for key in ("start_late_ns", "drain_ns", "max_dispatch_lag_ns"):
        if key in rows[0]:
            out[key] = max(row[key] for row in rows)
    histogram = Counter()
    for row in rows:
        histogram.update(row["histogram"])
    out["histogram"] = dict(histogram)
    out["max_worker_cpu_seconds"] = max(row["process_cpu_seconds"] for row in rows)
    out["worker_cpu_seconds"] = [row["process_cpu_seconds"] for row in rows]
    return out


async def run_on_workers(fn, processes):
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(fn(process)) for process in processes]
    return [task.result() for task in tasks]


async def sharded_workload(cfg, config_path, start_path):
    cpus = sorted(os.sched_getaffinity(0))
    workers = min(cfg["client_cores"], cfg["clients"])
    if len(cpus) < workers:
        raise ValueError(f"client worker count exceeds allowed CPUs ({len(cpus)})")
    processes = []

    async def ready(process):
        line = await process.stdout.readline()
        if line != b"READY\n":
            raise RuntimeError(f"client shard did not become ready: {line.decode(errors='replace').strip()}")

    async def collect(process):
        output, _ = await process.communicate()
        line = output.decode().strip()
        if process.returncode or not line.startswith("RESULT "):
            raise RuntimeError(f"client shard exit {process.returncode}: {line[-500:]}")
        return json.loads(line[7:])

    with tempfile.TemporaryDirectory(prefix=".drivers-", dir=config_path.parent) as directory:
        try:
            for i, shard in enumerate(split_config(cfg, workers)):
                path = Path(directory) / f"{i}.json"
                path.write_text(json.dumps(shard))
                processes.append(await asyncio.create_subprocess_exec(
                    "taskset", "-c", str(cpus[i]), sys.executable, str(Path(__file__).with_name("client.py")),
                    str(path), str(start_path), stdout=asyncio.subprocess.PIPE))
            # Children open their connections and acknowledge readiness before the epoch is set.
            await run_on_workers(ready, processes)
            print("READY", flush=True)
            return merge_rows(await run_on_workers(collect, processes))
        finally:
            running = [process for process in processes if process.returncode is None]
            for process in running:
                try:
                    process.terminate()
                except ProcessLookupError:
                    pass
            if running:
                # Drain the pipes while waiting even if a sibling failed before the start gate.
                async with asyncio.TaskGroup() as group:
                    for process in running:
                        group.create_task(drain_worker(process))


async def drain_worker(process):
    try:
        async with asyncio.timeout(2):
            await process.communicate()
    except TimeoutError:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        await process.communicate()
