#!/usr/bin/env python3
"""Closed-loop TCP KV workload, one event loop per client machine."""
from __future__ import annotations
import argparse
import asyncio
import collections
import json
import os
import pathlib
import random
import struct
import time

FMT = struct.Struct(">BQQQHBIQ")
BIN_NS = 10_000

def frame(payload):
    return struct.pack(">H", len(payload)) + payload

async def close(session):
    if session:
        session[1].close()
        try:
            await asyncio.wait_for(session[1].wait_closed(), 1)
        except (OSError, TimeoutError):
            pass

async def request_group(session, address, payload, operations, deadline, sent, hist):
    if session is None:
        session = await asyncio.open_connection(*address)
    reader, writer = session
    try:
        writer.write(payload)
        await writer.drain()
        reads = writes = late = 0
        for op in operations:
            size = struct.unpack(">H", await reader.readexactly(2))[0]
            if size not in (1, 9):
                raise ValueError(f"invalid response length {size}")
            reply = await reader.readexactly(size)
            if reply != b"\x00" and not (size == 9 and reply[0] == 1):
                raise ValueError(f"invalid/conflict response {reply.hex()}")
            now = time.monotonic_ns()
            if now < deadline:
                if hist is not None:
                    hist[(now - sent) // BIN_NS] += 1
                reads += op == 0
                writes += op == 1
            else:
                late += 1
        return session, reads, writes, late
    except BaseException:
        await close(session)
        raise

async def phase(cfg, sessions, seqs, rngs, begin, end, measure):
    delay = (begin - time.monotonic_ns()) / 1e9
    if delay > 0:
        await asyncio.sleep(delay)
    actual_start = time.monotonic_ns()
    if actual_start - begin > 100_000_000:
        raise RuntimeError("missed scheduled phase start by >100 ms (warmup drain or scheduler)")
    stop = asyncio.Event()
    async def worker(i):
        hist = collections.Counter()
        reads = writes = late = 0
        error = None
        batch = cfg["transport_batch"]
        identity = cfg["offset"] + i + 1
        target = cfg["targets"][i] if "targets" in cfg else (identity - 1) % len(cfg["addresses"])
        address = cfg["addresses"][target]
        rng = rngs[i]
        while not stop.is_set() and time.monotonic_ns() < end:
            ops, frames = [], []
            for _ in range(max(1, batch)):
                seqs[i] += 1
                op = int(rng.randrange(100) < cfg["write_pct"])
                key = rng.randrange(cfg["keys"])
                value = rng.getrandbits(64) if op else 0
                frames.append(frame(FMT.pack(0, identity, seqs[i], 0, 0, op, key, value)))
                ops.append(op)
            payload = b"".join(frames)
            if batch > 1:
                payload = frame(struct.pack(">BH", 6, batch)) + payload
            sent = time.monotonic_ns()
            try:
                async with asyncio.timeout(cfg["request_timeout"]):
                    sessions[i], r, w, l = await request_group(
                        sessions[i], address, payload, ops, end, sent, hist if measure else None)
                reads += r
                writes += w
                late += l
            except (OSError, TimeoutError, ValueError, asyncio.IncompleteReadError) as exc:
                error = f"client {identity}: {type(exc).__name__}: {exc}"
                stop.set()
                break
            finally:
                if batch == 0:
                    await close(sessions[i])
                    sessions[i] = None
        return hist, reads, writes, late, error
    rows = await asyncio.gather(*(worker(i) for i in range(cfg["clients"])))
    errors = [r[4] for r in rows if r[4]]
    if errors:
        raise RuntimeError("; ".join(errors))
    histogram = collections.Counter()
    for row in rows:
        histogram.update(row[0])
    return dict(histogram=dict(histogram), reads=sum(r[1] for r in rows),
                writes=sum(r[2] for r in rows), late=sum(r[3] for r in rows),
                start_late_ns=actual_start - begin,
                drain_ns=max(0, time.monotonic_ns() - end))

async def workload(cfg, start_file):
    sessions = [None] * cfg["clients"]
    seqs = [0] * cfg["clients"]
    rngs = [random.Random(cfg["seed"] + cfg["offset"] + i) for i in range(cfg["clients"])]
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
            await phase(cfg, sessions, seqs, rngs, begin, begin + warm, False)
        cpu0 = time.process_time_ns()
        row = await phase(cfg, sessions, seqs, rngs, measured, end, True)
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
