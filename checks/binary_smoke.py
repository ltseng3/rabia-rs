#!/usr/bin/env python3
"""Exercise RB11 and RC01 across three actual replicas."""
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
import tempfile
import time

from persistent_smoke import SERVER, receive, req, result

MAX_BODY = 1_572_864
OVERLOAD = object()


def u32(n):
    return struct.pack(">I", n)


def field(data):
    return u32(len(data)) + data


def put(key, value):
    return b"\x01" + field(key) + field(value)


def get(key):
    return b"\x00" + field(key)


def delete(key):
    return b"\x02" + field(key)


def reply(stream):
    size = struct.unpack(">I", receive(stream, 4))[0]
    body = receive(stream, size)
    if body == b"\x00":
        return None
    if body == b"\x03":
        return OVERLOAD
    assert body[0] == 1 and body[1:5] == u32(len(body) - 5)
    return body[5:]


def group(stream, *operations):
    body = bytes([len(operations)]) + b"".join(operations)
    stream.sendall(u32(len(body)) + body)
    first = reply(stream)
    if first == OVERLOAD:
        return OVERLOAD
    return [first, *(reply(stream) for _ in operations[1:])]


def check_concurrent_history(connect):
    """Check observed replies against an independent, bounded reference map."""
    key = b"concurrent\x00"
    other = key + b"\xff"
    plans = [
        [(put, key, b""), (get, other), (delete, key)],
        [(put, other, b"\xff\x80"), (get, key), (put, key, b"value")],
    ]

    def client(node, ops):
        rows = []
        with connect(node) as stream:
            for (operation, key, *value) in ops:
                start = time.monotonic_ns()
                (previous,) = group(stream, operation(key, *value))
                rows.append((start, time.monotonic_ns(), operation, key, value, previous))
        return rows

    with ThreadPoolExecutor(max_workers=2) as workers:
        tasks = [workers.submit(client, node, ops) for node, ops in enumerate(plans)]
        history = [record for task in tasks for record in task.result()]
    history.extend(client(2, [(get, key), (get, other)]))

    def possible(state, remaining):
        if not remaining:
            return True
        for i, (start, _, op, k, values, previous) in enumerate(remaining):
            if any(end <= start for _, end, *_ in remaining):
                continue
            if state.get(k) != previous:
                continue
            next_state = state.copy()
            if op is put:
                next_state[k] = values[0]
            elif op is delete:
                next_state.pop(k, None)
            if possible(next_state, remaining[:i] + remaining[i+1:]):
                return True
        return False

    assert possible({}, history), history


def exercise(folder, ordered=False, diagnostic=False):
    with ExitStack() as stack:
        holders = [stack.enter_context(socket.socket()) for _ in range(6)]
        for sock in holders:
            sock.bind(("127.0.0.1", 0))
        ports = [sock.getsockname()[1] for sock in holders]

    config = folder / "cluster.conf"
    config.write_text("114011\n42\n" + "".join(
        f"127.0.0.1:{ports[2*i]} 127.0.0.1:{ports[2*i+1]}\n" for i in range(3)
    ))
    env = dict(
        os.environ,
        RABIA_V16_POINT_BENCH=str(int(ordered)),
        RABIA_V16_SAMPLE_EVERY="1" if diagnostic else "0",
        RABIA_V16_POOL_SNAPSHOT="1" if diagnostic else "0",
        RABIA_BINARY_BATCH_TARGET_BYTES="4096" if ordered else str(256 * 1024),
        RABIA_PIPELINE_LANES="4",
        RABIA_CONSENSUS_WORKERS="2",
        RABIA_CONSENSUS_BATCH="2",
        RABIA_PEER_BATCH="8",
        RABIA_PEER_QUEUE_BYTES="1600000",
        RABIA_ADMISSION_BYTES=str(MAX_BODY + 3),
        RABIA_RECOVERY_INTERVAL_MS="100",
    )
    procs = []
    paused = None

    def connect(node, binary=True):
        end = time.monotonic() + 10
        while True:
            try:
                sock = socket.create_connection(("127.0.0.1", ports[2*node+1]), timeout=1)
                sock.settimeout(25)
                if binary:
                    sock.sendall(b"\x00\x00RC01")
                return sock
            except ConnectionRefusedError:
                if time.monotonic() > end or any(proc.poll() is not None for proc in procs):
                    raise
                time.sleep(0.05)

    with ExitStack() as stack:
        paths = [folder / f"node{i}.log" for i in range(3)]
        logs = [stack.enter_context(p.open("w")) for p in paths]
        try:
            for i, log in enumerate(logs):
                procs.append(subprocess.Popen([SERVER, config, str(i)], env=env, stdout=log, stderr=log))
            with connect(0) as a, connect(1) as b, connect(2) as c:
                key = b"\x00\xff\xc0\x00\x07"
                large = bytes(range(256)) * (8 if ordered else 600)
                # Both the operation-count target and the byte target split these
                # related operations; application order must survive lane routing.
                assert group(a, put(key, b""), put(key, large), put(key, large + b"x"), get(key)) == [
                    None, b"", large, large + b"x"
                ]
                assert group(b, get(key), delete(key), get(key)) == [large + b"x", large + b"x", None]

                scalar_key = u32(17)
                with connect(1, binary=False) as legacy:
                    legacy.sendall(req(101, 1, 1, 17, 258))
                    assert result(legacy) is None
                    assert group(c, get(scalar_key)) == [struct.pack(">Q", 258)]
                    assert group(c, put(scalar_key, b"binary")) == [struct.pack(">Q", 258)]
                    legacy.sendall(req(101, 2, 0, 17))
                    assert receive(legacy, 3) == b"\x00\x01\x04"
                    legacy.sendall(req(101, 3, 1, 17, 259))
                    assert receive(legacy, 3) == b"\x00\x01\x04"
                    assert group(c, get(scalar_key)) == [struct.pack(">Q", 259)]
                    legacy.sendall(req(101, 3, 1, 17, 259))
                    assert result(legacy) == 259
                    assert group(c, put(scalar_key, b"binary-again")) == [struct.pack(">Q", 259)]
                    legacy.sendall(req(101, 4, 2, 17))
                    assert receive(legacy, 3) == b"\x00\x01\x04"
                    assert group(c, get(scalar_key)) == [None]

                check_concurrent_history(connect)
                if ordered:
                    assert group(a, put(b"max", b"z" * 4096)) == [None]
                    for invalid in (put(b"", b"x"), put(b"too-large", b"x" * 4097)):
                        with connect(0) as refused:
                            body = b"\x02" + put(b"not-admitted", b"x") + invalid
                            refused.sendall(u32(len(body)) + body)
                            assert refused.recv(1) == b""
                    assert group(c, get(b"not-admitted"), get(b"max")) == [None, b"z" * 4096]
                else:
                    largest = b"z" * (MAX_BODY - 11)
                    assert group(a, put(b"", largest)) == [None]
                    # One more byte fits the wire body but exceeds the live
                    # admission budget after including the four-byte prefix.
                    assert group(a, put(b"", largest + b"x")) == OVERLOAD
                    assert group(c, get(b"")) == [largest]

                with connect(0) as malformed:
                    bad = b"\x02" + put(b"bad-prefix", b"would change state") + b"\x01" + u32(MAX_BODY + 1)
                    malformed.sendall(u32(len(bad)) + bad)
                    assert malformed.recv(1) == b""
                assert group(b, get(b"bad-prefix")) == [None]
                with connect(1) as malformed:
                    malformed.sendall(u32(MAX_BODY + 1))
                    assert malformed.recv(1) == b""

                procs[2].send_signal(signal.SIGSTOP)
                paused = procs[2]
                value = large if ordered else large * 7
                for i in range(5):
                    assert group(a, put(b"recovered-" + bytes([i]), value + bytes([i]))) == [None]
                paused.send_signal(signal.SIGCONT)
                paused = None
                for i in range(5):
                    assert group(c, get(b"recovered-" + bytes([i]))) == [value + bytes([i])]
                assert all(proc.poll() is None for proc in procs)
            if diagnostic:
                required = ("rabia_v16_stage owner=ordered_apply",
                            "rabia_v16_stage owner=merge_send",
                            "rabia_v16_stage owner=reply",
                            "rabia_v16_identity ", "rabia_v16_shape ",
                            "rabia_v16_pool ")
                end = time.monotonic() + 5
                while not all(all(marker in p.read_text(errors="replace")
                                  for marker in required) for p in paths):
                    assert time.monotonic() < end, "missing diagnostic evidence"
                    assert all(proc.poll() is None for proc in procs)
                    time.sleep(0.05)
                print("PASS: V16 diagnostics enabled on three replicas")
            print(f"PASS: ordered_point={ordered}: binary bounds, split batches, legacy interop, concurrent history, and replica catch-up")
        except BaseException:
            for path in paths:
                print(path.name, path.read_text(errors="replace")[-4000:])
            raise
        finally:
            if paused is not None:
                paused.send_signal(signal.SIGCONT)
            for proc in procs:
                if proc.poll() is None:
                    proc.terminate()
            for proc in procs:
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def capacity_boundary(folder):
    """A bounded service rejects a new group before modifying its KV state."""
    with ExitStack() as stack:
        holders = [stack.enter_context(socket.socket()) for _ in range(2)]
        for sock in holders:
            sock.bind(("127.0.0.1", 0))
        peer, client = [sock.getsockname()[1] for sock in holders]
    config = folder / "capacity.conf"
    config.write_text(f"114013\n42\n127.0.0.1:{peer} 127.0.0.1:{client}\n")
    env = dict(os.environ, RABIA_RETAINED_CLIENT_BYTES=str(MAX_BODY + 192))
    with (folder / "capacity.log").open("w+") as log:
        proc = subprocess.Popen([SERVER, config, "0"], env=env, stdout=log, stderr=log)
        try:
            until = time.monotonic() + 5
            while True:
                try:
                    stream = socket.create_connection(("127.0.0.1", client), timeout=5)
                    break
                except ConnectionRefusedError:
                    if proc.poll() is not None or time.monotonic() > until:
                        raise
                    time.sleep(.05)
            with stream:
                stream.sendall(b"\x00\x00RC01")
                assert group(stream, put(b"held", b"a" * 900_000)) == [None]
                assert group(stream, put(b"rejected", b"b" * 900_000)) is OVERLOAD
                assert group(stream, get(b"rejected"), get(b"held")) == [None, b"a" * 900_000]
            print("PASS: retained history stays readable after a pre-admission capacity refusal")
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=5)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
        exercise(Path(directory), ordered=True)
        exercise(Path(directory), ordered=True, diagnostic=True)
        capacity_boundary(Path(directory))
