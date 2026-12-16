#!/usr/bin/env python3
"""Closed- and open-loop TCP KV workloads over persistent client groups."""
from __future__ import annotations
import argparse
import asyncio
import collections
from dataclasses import dataclass
import json
import pathlib
import random
import struct
import time

from driver_pool import sharded_workload

FMT = struct.Struct(">BBIQ")
REQUEST_FRAME = struct.Struct(">HBBIQ")
GROUP_HEADER = struct.Struct(">HBH")
BIN_NS = 10_000
SECOND_NS = 1_000_000_000
BINARY_HELLO = b"\x00\x00RC01"
BINARY_MAX_BODY = 1_572_864
BINARY_MAX_FIELD = BINARY_MAX_BODY - 10
U32 = struct.Struct(">I")

def frame(payload):
    return struct.pack(">H", len(payload)) + payload

async def close(session):
    if session:
        session[1].close()
        try:
            await asyncio.wait_for(session[1].wait_closed(), 1)
        except (OSError, TimeoutError):
            pass

@dataclass(slots=True)
class Replies:
    reads: int = 0
    writes: int = 0
    late: int = 0
    rejected: int = 0
    sent_wire_bytes: int = 0
    received_wire_bytes: int = 0

    @property
    def count(self):
        return self.reads + self.writes + self.late + self.rejected


async def connect_session(address, binary):
    session = await asyncio.open_connection(*address)
    if binary:
        try:
            session[1].write(BINARY_HELLO)
            await session[1].drain()
        except BaseException:
            await close(session)
            raise
    return session


async def read_reply(reader, binary):
    prefix_size = 4 if binary else 2
    prefix = await reader.readexactly(prefix_size)
    size = int.from_bytes(prefix, "big")
    if (binary and not 1 <= size <= 5 + BINARY_MAX_FIELD
            or not binary and size not in (1, 9)):
        raise ValueError(f"invalid response length {size}")
    reply = await reader.readexactly(size)
    if reply in (b"\x00", b"\x03"):
        return reply, prefix_size + size
    if binary:
        valid = size >= 5 and reply[0] == 1 and U32.unpack_from(reply, 1)[0] == size - 5
    else:
        valid = size == 9 and reply[0] == 1
    if not valid:
        raise ValueError(f"invalid response tag or value length: tag={reply[0]} size={size}")
    return reply, prefix_size + size


async def request_group(session, address, payload, operations, deadline, scheduled, hist, replies,
                        *, send_by=None, mark_sent=None, binary=False):
    if session is None:
        session = await connect_session(address, binary)
    reader, writer = session
    try:
        if send_by is not None and time.monotonic_ns() >= send_by:
            return session
        writer.write(payload)
        replies.sent_wire_bytes = len(payload)
        if mark_sent is not None:
            mark_sent()
        await writer.drain()
        for i, op in enumerate(operations):
            reply, wire_size = await read_reply(reader, binary)
            replies.received_wire_bytes += wire_size
            if reply == b"\x03":
                if i != 0:
                    raise ValueError("overload after a previous reply")
                replies.rejected = len(operations)
                return session
            now = time.monotonic_ns()
            if now < deadline:
                if hist is not None:
                    hist[(now - scheduled) // BIN_NS] += 1
                if op:
                    replies.writes += 1
                else:
                    replies.reads += 1
            else:
                replies.late += 1
        return session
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


def make_group(cfg, rng, count):
    """Encode the group's requests into a single allocation and TCP write."""
    if cfg.get("client_protocol") == "binary":
        return make_binary_group(cfg, rng, count)
    prefix = GROUP_HEADER.size if count > 1 else 0
    payload = bytearray(prefix + count * REQUEST_FRAME.size)
    if prefix:
        GROUP_HEADER.pack_into(payload, 0, 3, 6, count)
    operations = []
    write_pct, keys = cfg["write_pct"], cfg["keys"]
    for i in range(count):
        op = int(rng.randrange(100) < write_pct)
        key = rng.randrange(keys)
        value = rng.getrandbits(64) if op else 0
        REQUEST_FRAME.pack_into(payload, prefix + i * REQUEST_FRAME.size,
                                FMT.size, 7, op, key, value)
        operations.append(op)
    return operations, payload


def make_binary_group(cfg, rng, count):
    key_bytes, value_bytes = cfg["key_bytes"], cfg["value_bytes"]
    body = bytearray([count])
    operations = []
    for _ in range(count):
        op = int(rng.randrange(100) < cfg["write_pct"])
        key = rng.randrange(cfg["keys"]).to_bytes(key_bytes, "big")
        body.append(op)
        body.extend(U32.pack(key_bytes))
        body.extend(key)
        if op:
            body.extend(U32.pack(value_bytes))
            body.extend(rng.randbytes(value_bytes))
        operations.append(op)
    return operations, U32.pack(len(body)) + body


async def phase(cfg, sessions, rngs, begin, end, measure):
    start_late = await wait_for_phase(begin)
    stop = asyncio.Event()
    binary = cfg.get("client_protocol") == "binary"

    async def worker(i):
        hist = collections.Counter()
        totals = Replies()
        error = None
        batch = cfg["transport_batch"]
        count = max(1, batch)
        identity = cfg["offset"] + i + 1
        address = cfg["addresses"][target(cfg, i)]
        rng = rngs[i]
        while not stop.is_set() and time.monotonic_ns() < end:
            ops, payload = make_group(cfg, rng, count)
            sent = time.monotonic_ns()
            replies = Replies()
            try:
                async with asyncio.timeout(cfg["request_timeout"]):
                    sessions[i] = await request_group(
                        sessions[i], address, payload, ops, end, sent, hist if measure else None, replies,
                        binary=binary)
                totals.reads += replies.reads
                totals.writes += replies.writes
                totals.late += replies.late
                totals.rejected += replies.rejected
                totals.sent_wire_bytes += replies.sent_wire_bytes
                totals.received_wire_bytes += replies.received_wire_bytes
                if replies.rejected:
                    await asyncio.sleep(.001)
            except (OSError, TimeoutError, ValueError, asyncio.IncompleteReadError) as exc:
                error = f"client {identity}: {type(exc).__name__}: {exc}"
                stop.set()
                break
            finally:
                if batch == 0:
                    await close(sessions[i])
                    sessions[i] = None
        return hist, totals, error

    rows = await asyncio.gather(*(worker(i) for i in range(cfg["clients"])))
    errors = [error for _, _, error in rows if error]
    if errors:
        raise RuntimeError("; ".join(errors))
    histogram = collections.Counter()
    for hist, _, _ in rows:
        histogram.update(hist)
    return dict(histogram=dict(histogram), reads=sum(r.reads for _, r, _ in rows),
                writes=sum(r.writes for _, r, _ in rows), late=sum(r.late for _, r, _ in rows),
                rejected=sum(r.rejected for _, r, _ in rows), start_late_ns=start_late,
                sent_wire_bytes=sum(r.sent_wire_bytes for _, r, _ in rows),
                received_wire_bytes=sum(r.received_wire_bytes for _, r, _ in rows),
                drain_ns=max(0, time.monotonic_ns() - end))


def groups_before(since_begin, rate, stride):
    """Count group due times strictly before the supplied timestamp."""
    return (max(0, since_begin) * rate + stride - 1) // stride


async def open_phase(cfg, sessions, rngs, begin, end, measure):
    """Schedule groups by operation rate, with at most one RPC per socket."""
    start_late = await wait_for_phase(begin)
    binary = cfg.get("client_protocol") == "binary"
    rate = cfg["host_offer_rate"]
    width = cfg.get("transport_batch", 1)
    max_lag = cfg.get("send_lag_us", 5000) * 1000
    scheduled = (rate * (end - begin) + SECOND_NS - 1) // SECOND_NS
    group_count = (scheduled + width - 1) // width
    stride = width * SECOND_NS
    idle = {}
    target_cycle = [target(cfg, i) for i in range(cfg["clients"])]
    for i, dest in enumerate(target_cycle):
        idle.setdefault(dest, collections.deque()).append(i)
    pending = set()
    hist = collections.Counter()
    counts = dict(sent=0, sent_groups=0, rejected=0, unknown=0, reads=0, writes=0, late=0,
                  pool_missed=0, pacing_missed=0, pre_send_failed=0,
                  sent_wire_bytes=0, received_wire_bytes=0)
    invalid_responses = []
    max_dispatch_lag = 0

    async def issue(i, due, count, available):
        nonlocal max_dispatch_lag
        sent = False
        replies = Replies()

        def mark_sent():
            nonlocal sent, max_dispatch_lag
            sent = True
            counts["sent"] += count
            counts["sent_groups"] += 1
            max_dispatch_lag = max(max_dispatch_lag, time.monotonic_ns() - due)

        send_by = min(end, due + max_lag)
        try:
            if time.monotonic_ns() >= send_by:
                counts["pacing_missed"] += count
                return
            ops, payload = make_group(cfg, rngs[i], count)
            async with asyncio.timeout(cfg["request_timeout"]):
                sessions[i] = await request_group(
                    sessions[i], cfg["addresses"][target_cycle[i]], payload, ops, end, due,
                    hist if measure else None, replies, send_by=send_by, mark_sent=mark_sent, binary=binary)
            if not sent:
                counts["pacing_missed"] += count
        except (OSError, TimeoutError, asyncio.IncompleteReadError):
            if sent:
                counts["unknown"] += count - replies.count
            else:
                counts["pre_send_failed"] += count
            sessions[i] = None
        except Exception as exc:
            invalid_responses.append(f"{type(exc).__name__}: {exc}")
            sessions[i] = None
        finally:
            counts["reads"] += replies.reads
            counts["writes"] += replies.writes
            counts["late"] += replies.late
            counts["rejected"] += replies.rejected
            counts["sent_wire_bytes"] += replies.sent_wire_bytes
            counts["received_wire_bytes"] += replies.received_wire_bytes
            available.append(i)

    def operations_before(index):
        return min(scheduled, index * width)

    try:
        index = 0
        while index < group_count and not invalid_responses:
            now = time.monotonic_ns()
            if now >= end:
                counts["pacing_missed"] += scheduled - operations_before(index)
                break
            # Fast-forward expired opportunities instead of replaying a stale backlog.
            live = min(group_count, groups_before(now - begin - max_lag + 1, rate, stride))
            if live > index:
                counts["pacing_missed"] += operations_before(live) - operations_before(index)
                index = live
                if index == group_count:
                    break
            due = begin + index * stride // rate
            if now < due:
                await asyncio.sleep((due - now) / SECOND_NS)
                continue
            while index < group_count and begin + index * stride // rate <= now:
                due = begin + index * stride // rate
                count = operations_before(index + 1) - operations_before(index)
                available = idle[target_cycle[index % len(target_cycle)]]
                index += 1
                if available:
                    task = asyncio.create_task(issue(available.popleft(), due, count, available))
                    pending.add(task)
                    task.add_done_callback(pending.discard)
                else:
                    counts["pool_missed"] += count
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
    rngs = [random.Random(cfg["seed"] + cfg["offset"] + i) for i in range(cfg["clients"])]
    run_phase = open_phase if cfg.get("offered_ops_s", 0) else phase
    if run_phase is open_phase:
        async def prepare(i):
            async with asyncio.timeout(cfg["request_timeout"]):
                sessions[i] = await connect_session(
                    cfg["addresses"][target(cfg, i)], cfg.get("client_protocol") == "binary")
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
            await run_phase(cfg, sessions, rngs, begin, begin + warm, False)
        cpu0 = time.process_time_ns()
        row = await run_phase(cfg, sessions, rngs, measured, end, True)
        row["process_cpu_seconds"] = (time.process_time_ns() - cpu0) / SECOND_NS
        row["max_worker_cpu_seconds"] = row["process_cpu_seconds"]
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
        cfg = json.loads(a.config.read_text())
        if cfg.get("client_cores", 1) > 1:
            result = asyncio.run(sharded_workload(cfg, a.config, a.start))
        else:
            result = asyncio.run(workload(cfg, a.start))
        print("RESULT " + json.dumps(result, separators=(",", ":")), flush=True)
    except Exception as exc:
        print(f"ERROR {type(exc).__name__}: {exc}", flush=True)
        raise SystemExit(1)

if __name__ == "__main__":
    main()
