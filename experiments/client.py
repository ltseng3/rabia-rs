#!/usr/bin/env python3
"""Closed- and open-loop TCP KV workloads, one event loop per client machine."""
from __future__ import annotations
import argparse
import asyncio
import collections
import json
import pathlib
import random
import struct
import time

FMT = struct.Struct(">BQQQHBIQ")
BIN_NS = 10_000
SECOND_NS = 1_000_000_000

def frame(payload):
    return struct.pack(">H", len(payload)) + payload

async def close(session):
    if session:
        session[1].close()
        try:
            await asyncio.wait_for(session[1].wait_closed(), 1)
        except (OSError, TimeoutError):
            pass

async def request_group(session, address, payload, operations, deadline, scheduled, hist,
                        mark_sent=None):
    if session is None:
        session = await asyncio.open_connection(*address)
    reader, writer = session
    try:
        if mark_sent is not None and time.monotonic_ns() >= deadline:
            return session, 0, 0, 0, 0
        writer.write(payload)
        if mark_sent is not None:
            mark_sent()
        await writer.drain()
        reads = writes = late = 0
        for i, op in enumerate(operations):
            size = struct.unpack(">H", await reader.readexactly(2))[0]
            if size not in (1, 9):
                raise ValueError(f"invalid response length {size}")
            reply = await reader.readexactly(size)
            if reply == b"\x03" and i == 0:
                return session, 0, 0, 0, len(operations)
            if reply != b"\x00" and not (size == 9 and reply[0] == 1):
                raise ValueError(f"invalid/conflict response {reply.hex()}")
            now = time.monotonic_ns()
            if now < deadline:
                if hist is not None:
                    hist[(now - scheduled) // BIN_NS] += 1
                reads += op == 0
                writes += op == 1
            else:
                late += 1
        return session, reads, writes, late, 0
    except BaseException:
        await close(session)
        raise

async def wait_for_phase(begin):
    delay = (begin - time.monotonic_ns()) / 1e9
    if delay > 0:
        await asyncio.sleep(delay)
    actual_start = time.monotonic_ns()
    if actual_start - begin > 100_000_000:
        raise RuntimeError("missed scheduled phase start by >100 ms (warmup drain or scheduler)")
    return actual_start - begin


def target(cfg, i):
    return cfg["targets"][i] if "targets" in cfg else (cfg["offset"] + i) % len(cfg["addresses"])


def make_request(cfg, identity, sequence, rng):
    op = int(rng.randrange(100) < cfg["write_pct"])
    key = rng.randrange(cfg["keys"])
    value = rng.getrandbits(64) if op else 0
    return op, frame(FMT.pack(0, identity, sequence, 0, 0, op, key, value))


async def phase(cfg, sessions, seqs, rngs, begin, end, measure):
    start_late = await wait_for_phase(begin)
    stop = asyncio.Event()

    async def worker(i):
        hist = collections.Counter()
        reads = writes = late = rejected = 0
        error = None
        batch = cfg["transport_batch"]
        identity = cfg["offset"] + i + 1
        address = cfg["addresses"][target(cfg, i)]
        rng = rngs[i]
        while not stop.is_set() and time.monotonic_ns() < end:
            ops, frames = [], []
            for _ in range(max(1, batch)):
                seqs[i] += 1
                op, payload = make_request(cfg, identity, seqs[i], rng)
                frames.append(payload)
                ops.append(op)
            payload = b"".join(frames)
            if batch > 1:
                payload = frame(struct.pack(">BH", 6, batch)) + payload
            sent = time.monotonic_ns()
            try:
                async with asyncio.timeout(cfg["request_timeout"]):
                    sessions[i], r, w, l, busy = await request_group(
                        sessions[i], address, payload, ops, end, sent, hist if measure else None)
                reads += r
                writes += w
                late += l
                rejected += busy
                if busy:
                    await asyncio.sleep(.001)
            except (OSError, TimeoutError, ValueError, asyncio.IncompleteReadError) as exc:
                error = f"client {identity}: {type(exc).__name__}: {exc}"
                stop.set()
                break
            finally:
                if batch == 0:
                    await close(sessions[i])
                    sessions[i] = None
        return hist, reads, writes, late, rejected, error
    rows = await asyncio.gather(*(worker(i) for i in range(cfg["clients"])))
    errors = [r[5] for r in rows if r[5]]
    if errors:
        raise RuntimeError("; ".join(errors))
    histogram = collections.Counter()
    for row in rows:
        histogram.update(row[0])
    return dict(histogram=dict(histogram), reads=sum(r[1] for r in rows),
                writes=sum(r[2] for r in rows), late=sum(r[3] for r in rows),
                rejected=sum(r[4] for r in rows), start_late_ns=start_late,
                drain_ns=max(0, time.monotonic_ns() - end))


async def open_phase(cfg, sessions, seqs, rngs, begin, end, measure):
    """A fixed schedule with no unbounded queue and at most one RPC per socket."""
    start_late = await wait_for_phase(begin)
    rate = cfg["host_offer_rate"]
    scheduled = (rate * (end - begin) + SECOND_NS - 1) // SECOND_NS
    idle = {}
    for i in range(cfg["clients"]):
        idle.setdefault(target(cfg, i), collections.deque()).append(i)
    # The fixed cycle follows the controller's balanced target assignments.
    target_cycle = [target(cfg, i) for i in range(cfg["clients"])]
    pending = set()
    hist = collections.Counter()
    counts = dict(sent=0, rejected=0, unknown=0, reads=0, writes=0, late=0)
    invalid_responses = []
    max_dispatch_lag = 0

    async def issue(i, due, available):
        nonlocal max_dispatch_lag
        sent = False

        def mark_sent():
            nonlocal sent, max_dispatch_lag
            sent = True
            counts["sent"] += 1
            max_dispatch_lag = max(max_dispatch_lag, time.monotonic_ns() - due)

        try:
            seqs[i] += 1
            request_id = cfg["offset"] + i + 1
            op, payload = make_request(cfg, request_id, seqs[i], rngs[i])
            async with asyncio.timeout(cfg["request_timeout"]):
                sessions[i], reads, writes, late, rejected = await request_group(
                    sessions[i], cfg["addresses"][target(cfg, i)], payload, (op,), end, due,
                    hist if measure else None, mark_sent)
            counts["reads"] += reads
            counts["writes"] += writes
            counts["late"] += late
            counts["rejected"] += rejected
        except (OSError, TimeoutError, asyncio.IncompleteReadError):
            counts["unknown"] += int(sent)
            sessions[i] = None
        except Exception as exc:
            invalid_responses.append(f"{type(exc).__name__}: {exc}")
            sessions[i] = None
        finally:
            available.append(i)

    try:
        index = 0
        while index < scheduled and not invalid_responses:
            now = time.monotonic_ns()
            if now >= end:
                break
            due = begin + index * SECOND_NS // rate
            if now < due:
                await asyncio.sleep((due - now) / SECOND_NS)
                continue
            while index < scheduled and begin + index * SECOND_NS // rate <= now:
                due = begin + index * SECOND_NS // rate
                available = idle[target_cycle[index % len(target_cycle)]]
                index += 1
                if available:
                    task = asyncio.create_task(issue(available.popleft(), due, available))
                    pending.add(task)
                    task.add_done_callback(pending.discard)
                # Yield even when the generator is behind so replies can free sockets.
                if index % 64 == 0:
                    break
            await asyncio.sleep(0)
        if pending:
            await asyncio.gather(*pending)
    finally:
        for task in list(pending):
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
    if invalid_responses:
        raise ValueError(invalid_responses[0])
    return dict(**counts, scheduled=scheduled, unsent=scheduled - counts["sent"],
                histogram=dict(hist), start_late_ns=start_late, max_dispatch_lag_ns=max_dispatch_lag,
                drain_ns=max(0, time.monotonic_ns() - end))


async def workload(cfg, start_file):
    sessions = [None] * cfg["clients"]
    seqs = [0] * cfg["clients"]
    rngs = [random.Random(cfg["seed"] + cfg["offset"] + i) for i in range(cfg["clients"])]
    run_phase = open_phase if cfg.get("offered_ops_s", 0) else phase
    if run_phase is open_phase:
        async def prepare(i):
            async with asyncio.timeout(cfg["request_timeout"]):
                sessions[i] = await asyncio.open_connection(*cfg["addresses"][target(cfg, i)])
        try:
            async with asyncio.TaskGroup() as group:
                for i in range(cfg["clients"]):
                    group.create_task(prepare(i))
        except BaseException:
            await asyncio.gather(*(close(s) for s in sessions))
            raise
    print("READY", flush=True)
    deadline = time.monotonic() + 90
    while not start_file.exists():
        if time.monotonic() > deadline:
            raise TimeoutError("start gate")
        await asyncio.sleep(.02)
    start = json.loads(start_file.read_text())["start_ns"]
    # Use wall clock only to translate the shared epoch; durations use monotonic.
    wall, mono = time.time_ns(), time.monotonic_ns()
    begin = mono + start - wall
    warm = int(cfg["warmup_seconds"] * 1e9)
    measured = begin + warm + int(cfg["drain_gap_seconds"] * 1e9)
    end = measured + int(cfg["duration_seconds"] * 1e9)
    try:
        if warm:
            await run_phase(cfg, sessions, seqs, rngs, begin, begin + warm, False)
        cpu0 = time.process_time_ns()
        row = await run_phase(cfg, sessions, seqs, rngs, measured, end, True)
        row["process_cpu_seconds"] = (time.process_time_ns() - cpu0) / 1e9
        row["measurement_seconds"] = cfg["duration_seconds"]
        row["completed"] = row["reads"] + row["writes"]
        row["node"] = cfg["node"]
        row["trial_id"] = cfg["trial_id"]
        row["clients"] = cfg["clients"]
        row["bin_ns"] = BIN_NS
        row["scheduled_measurement_ns"] = start + warm + int(cfg["drain_gap_seconds"] * 1e9)
        row["errors"] = 0
        return row
    finally:
        await asyncio.gather(*(close(s) for s in sessions))

def main():
    p = argparse.ArgumentParser()
    p.add_argument("config", type=pathlib.Path)
    p.add_argument("start", type=pathlib.Path)
    a = p.parse_args()
    try:
        result = asyncio.run(workload(json.loads(a.config.read_text()), a.start))
        print("RESULT " + json.dumps(result, separators=(",", ":")), flush=True)
    except Exception as exc:
        print(f"ERROR {type(exc).__name__}: {exc}", flush=True)
        raise SystemExit(1)

if __name__ == "__main__":
    main()
