#!/usr/bin/env python3
"""Private canonical TCP fixture smoke, with an independent exact-byte oracle.

Local mode launches only its own child processes on temporary loopback ports.
Remote mode sends the same bounded scenario to an already-started fresh cluster.
Never retries an ambiguous submission; no throughput or liveness proof.
"""
import argparse
import json
import os
import random
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = "runtime::v16_canonical::tests::canonical_test_replica"
MAX_FRAME = 2 * 1024 * 1024
BUSY = b"\x03"
TOO_LARGE = b"\x04"


def field(data):
    return struct.pack(">I", len(data)) + data


def span(key, broad=False):
    return bytes([2 if broad else 0]) + field(key)


def put(key, value, previous=False):
    return bytes([1, int(previous)]) + field(key) + field(value)


def read(key, broad=False, limit=0, keys=False, count=False):
    return bytes([0, int(keys) | (int(count) << 1)]) + struct.pack(">q", limit) + span(key, broad)


def delete(key, broad=False, previous=False):
    return bytes([2, int(previous)]) + span(key, broad)


def command(ops):
    assert 1 <= len(ops) <= 128
    return b"V16\x01" + bytes([len(ops)]) + b"".join(ops)


def header(kind, revision):
    return b"R16\x01" + bytes([kind]) + struct.pack(">q", revision)


def entry(key, value, create, mod, version):
    payload = b"\x00" if value is None else b"\x01" + field(value)
    return field(key) + payload + struct.pack(">qqq", create, mod, version)


def entries(items):
    return struct.pack(">I", len(items)) + b"".join(items)


def put_reply(revision, previous=None):
    return header(1, revision) + (b"\x00" if previous is None else b"\x01" + previous)


def read_reply(revision, count, items=(), more=False):
    return header(0, revision) + struct.pack(">Q?", count, more) + entries(items)


def delete_reply(revision, count, items=()):
    return header(2, revision) + struct.pack(">Q", count) + entries(items)


def error_reply(code):
    return b"R16\x01\x03" + bytes([code])


def recv_exact(sock, count):
    out = bytearray()
    while len(out) < count:
        piece = sock.recv(count - len(out))
        if not piece:
            raise EOFError(f"short response: {len(out)}/{count}")
        out.extend(piece)
    return bytes(out)


def frame(sock):
    size = struct.unpack(">I", recv_exact(sock, 4))[0]
    if not 1 <= size <= MAX_FRAME:
        raise AssertionError(f"unexpected reply frame length {size}")
    return recv_exact(sock, size)


def connect(addr):
    sock = socket.create_connection(addr, timeout=40)
    try:
        sock.settimeout(40)
        sock.sendall(b"\x00\x00R16C")
        return sock
    except BaseException:
        sock.close()
        raise


def send(sock, body):
    sock.sendall(field(body))


def check(sock, ops, expected):
    send(sock, command(ops))
    for offset, want in enumerate(expected):
        got = frame(sock)
        if got != want:
            raise AssertionError(
                f"offset {offset}: expected {want.hex()}, got {got.hex()}"
            )


def scenario(addresses, pressure=True, crash=None):
    groups = 0
    confirmed = 0

    def call(replica, ops, expected):
        nonlocal groups, confirmed
        with connect(addresses[replica]) as sock:
            check(sock, ops, expected)
        groups += 1
        confirmed += len(expected)

    a = entry(b"a", b"A", 2, 2, 1)
    b = entry(b"b", b"B", 3, 3, 1)
    call(0, [put(b"a", b"A", True), put(b"b", b"B"), read(b"a"), read(b"b")],
         [put_reply(2), put_reply(3), read_reply(3, 1, [a]), read_reply(3, 1, [b])])
    if crash is not None:
        crash(0)

    # Same-shape operations, keys-only vs empty-value presence, metadata,
    # and ordered state changes, from a different origin.
    c = entry(b"a", b"C", 2, 4, 2)
    call(1, [
        read(b"a", broad=True, limit=1, keys=True),
        read(b"a", broad=True, count=True),
        put(b"a", b"C", True),
        delete(b"b", previous=True),
        read(b"a", broad=True),
    ], [
        read_reply(3, 2, [entry(b"a", None, 2, 2, 1)], more=True),
        read_reply(3, 2), put_reply(4, a), delete_reply(5, 1, [b]),
        read_reply(5, 1, [c]),
    ])
    empty = entry(b"c", b"", 6, 6, 1)
    call(2, [
        put(b"c", b""), read(b"c"), delete(b"a", broad=True, previous=True),
        read(b"a", broad=True),
    ], [put_reply(6), read_reply(6, 1, [empty]),
        delete_reply(7, 2, [c, empty]), read_reply(7, 0)])

    if pressure:
        # 128 worst-case broad previous-value deletes exceed the fixture's
        # default 64 MiB local reply budget. No order/identity/state mutation.
        with connect(addresses[1]) as sock:
            send(sock, command([delete(b"d", broad=True, previous=True)] * 128))
            assert frame(sock) == TOO_LARGE
            check(sock, [read(b"d", broad=True, count=True)], [read_reply(7, 0)])
        groups += 2
        confirmed += 1

    # 128-op batch and one additional key exceed scan/delete count policy.
    keys = [f"d{i:03}".encode() for i in range(129)]
    call(1, [put(key, b"v") for key in keys[:128]],
         [put_reply(8 + i) for i in range(128)])
    call(2, [put(keys[128], b"v")], [put_reply(136)])
    call(1, [
        read(b"d", broad=True, count=True),
        delete(b"d", broad=True),
        read(keys[128]),
    ], [
        error_reply(4), error_reply(4),
        read_reply(136, 1, [entry(keys[128], b"v", 136, 136, 1)]),
    ])

    # One confirmed response implies the whole group was executed by
    # this full-result fixture. Disconnect before consuming later frames.
    with connect(addresses[2]) as sock:
        send(sock, command([put(b"x", b"XX"), put(b"y", b"YY")]))
        assert frame(sock) == put_reply(137)
    groups += 1
    confirmed += 1
    call(1, [read(b"x"), read(b"y")], [
        read_reply(138, 1, [entry(b"x", b"XX", 137, 137, 1)]),
        read_reply(138, 1, [entry(b"y", b"YY", 138, 138, 1)]),
    ])

    # Invalid trailing bytes must not be admitted as a valid Put.
    with connect(addresses[1]) as sock:
        send(sock, command([put(b"z", b"invalid")]) + b"\x00")
        assert sock.recv(1) == b"", "malformed body was not rejected"
    call(2, [read(b"z")], [read_reply(138, 0)])

    # Every surviving replica serves the same final ordered read.
    for index in range(1 if crash else 0, len(addresses)):
        call(index, [read(b"x"), read(keys[128])], [
            read_reply(138, 1, [entry(b"x", b"XX", 137, 137, 1)]),
            read_reply(138, 1, [entry(keys[128], b"v", 136, 136, 1)]),
        ])
    print(json.dumps({"result": "PASS", "groups": groups,
                      "confirmed_frames": confirmed, "final_revision": 138,
                      "replicas": len(addresses), "crash_one": crash is not None,
                      "pressure": pressure}), flush=True)


def model_scenario(addresses, rounds, seed):
    """Sequential groups over rotating origins; compare exact reply bytes.

    Small bounded keyspace deliberately avoids negotiated scan/change limits.
    Keep expected state independently of the server. No ambiguous retries.
    """
    rng = random.Random(seed)
    keys = [bytes([prefix, suffix]) for prefix in (0, 97, 255)
            for suffix in range(5)]
    state = {}
    revision = 1
    confirmed = 0

    def selected(key, broad):
        return sorted(k for k in state if k >= key) if broad else (
            [key] if key in state else [])

    def image(key, keys_only=False):
        value, create, mod, version = state[key]
        return entry(key, None if keys_only else value, create, mod, version)

    def operation():
        nonlocal revision
        key = rng.choice(keys)
        kind = rng.randrange(5)
        if kind < 2:
            value = bytes(rng.randrange(256) for _ in range(rng.randrange(33)))
            previous = bool(rng.randrange(2))
            old = image(key) if previous and key in state else None
            revision += 1
            if key in state:
                _, create, _, version = state[key]
                state[key] = (value, create, revision, version + 1)
            else:
                state[key] = (value, revision, revision, 1)
            return put(key, value, previous), put_reply(revision, old)
        broad = bool(rng.randrange(2))
        matches = selected(key, broad)
        if kind == 2:
            previous = bool(rng.randrange(2))
            old = [image(k) for k in matches] if previous else []
            if matches:
                revision += 1
                for k in matches:
                    del state[k]
            return delete(key, broad, previous), delete_reply(revision, len(matches), old)
        limit = rng.choice((0, 1, 2, 4))
        keys_only = bool(rng.randrange(2))
        count_only = kind == 4
        page = matches[:limit] if limit else matches
        if count_only:
            items, more = [], False
        else:
            items = [image(k, keys_only) for k in page]
            more = len(page) < len(matches)
        return (read(key, broad, limit, keys_only, count_only),
                read_reply(revision, len(matches), items, more))

    for step in range(rounds):
        ops, expected = zip(*(operation() for _ in range(rng.randrange(1, 9))))
        origin = step % len(addresses)
        try:
            with connect(addresses[origin]) as sock:
                check(sock, ops, expected)
        except Exception as exc:
            raise AssertionError(
                f"model seed={seed}, step={step}, origin={origin}, "
                f"command={command(ops).hex()}"
            ) from exc
        confirmed += len(expected)
    # Independent final ordered read through every origin, including all
    # metadata and values. These are not direct local-state probes.
    expected = read_reply(revision, len(state), [image(k) for k in sorted(state)])
    for addr in addresses:
        with connect(addr) as sock:
            check(sock, [read(b"\x00", broad=True)], [expected])
        confirmed += 1
    print(json.dumps({"result": "PASS", "scenario": "seeded-model",
                      "seed": seed, "groups": rounds + len(addresses),
                      "confirmed_frames": confirmed, "final_revision": revision,
                      "final_keys": len(state), "replicas": len(addresses)}), flush=True)


def test_binary(cargo):
    cmd = [cargo, "+1.99.1", "test", "--locked", "--release", "--lib",
           "--no-run", "--message-format=json"]
    result = subprocess.run(cmd, cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE)
    candidates = []
    for line in result.stdout.splitlines():
        event = json.loads(line)
        if (event.get("reason") == "compiler-artifact" and event.get("executable")
                and event.get("profile", {}).get("test")
                and event.get("target", {}).get("name") == "rabia_rs"):
            candidates.append(Path(event["executable"]))
    assert len(candidates) == 1, candidates
    return candidates[0].resolve()


def ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket()
            sockets.append(sock)
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def addresses(config):
    lines = [line.strip() for line in config.read_text().splitlines()
             if line.strip() and not line.lstrip().startswith("#")]
    result = []
    for line in lines[2:]:
        peer, client = line.split()
        del peer
        host, port = client.rsplit(":", 1)
        result.append((host.strip("[]"), int(port)))
    assert len(result) in (3, 5), "fixture expects 3 or 5 replicas"
    return result


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def local(args, out):
    binary = args.binary.resolve() if args.binary else test_binary(args.cargo)
    p = ports(2 * args.replicas)
    config = out / "cluster.conf"
    config.write_text(f"{secrets.randbits(63)}\n42\n" + "".join(
        f"127.0.0.1:{p[2*i]} 127.0.0.1:{p[2*i+1]}\n" for i in range(args.replicas)))
    addrs = addresses(config)
    processes, logs = [], []
    # Do not inherit experimental RABIA settings from unrelated trials.
    env = {k: v for k, v in os.environ.items() if not k.startswith("RABIA_")}
    env.update({
        "RABIA_CANONICAL_TEST_CONFIG": str(config.resolve()),
        "RABIA_CANONICAL_TEST_REPLY_BYTES": str(64 * 1024 * 1024),
        "RABIA_CANONICAL_TEST_VALUE_BYTES": str(args.value_pool_mib * 1024 * 1024),
        "RABIA_CANONICAL_TEST_ENCODER_SLOTS": str(args.encoder_slots),
        "RABIA_CANONICAL_TEST_REPACK_OPS": str(args.repack_ops),
        "RABIA_PEER_PLANES": str(int(args.peer_planes)),
        "RABIA_PIPELINE_LANES": str(args.lanes),
        "RABIA_CONSENSUS_WORKERS": str(min(args.lanes, 4)),
        "RABIA_WEAK_MVC_ALL": "0",
        "RABIA_STATS": "1",
    })
    try:
        for i in range(args.replicas):
            log = (out / f"replica-{i}.log").open("w")
            logs.append(log)
            processes.append(subprocess.Popen(
                [str(binary), "--ignored", "--exact", FIXTURE, "--nocapture"],
                cwd=ROOT, env=dict(env, RABIA_CANONICAL_TEST_ID=str(i)),
                stdout=log, stderr=subprocess.STDOUT))
        for i, address in enumerate(addrs):
            deadline = time.monotonic() + 15
            while True:
                assert processes[i].poll() is None, f"replica {i} exited"
                try:
                    with socket.create_connection(address, timeout=0.2):
                        pass
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
        if args.native_load:
            targets = ",".join(f"{host}:{port}" for host, port in addrs)
            result = subprocess.run(
                [str(binary), "--ignored", "--exact",
                 "runtime::v16_canonical::tests::canonical_native_test_client", "--nocapture"],
                cwd=ROOT, env=dict(env, RABIA_CANONICAL_NATIVE_ARGS=
                                  f"{targets} 6 4 256 mixed 0 1 2"),
                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
            (out / "native-client.txt").write_text(result.stdout + result.stderr)
            assert result.returncode == 0, result.stdout + result.stderr
            records = [json.loads(line) for line in result.stdout.splitlines()
                       if line.startswith('{"result":"PASS"')]
            assert len(records) == 1, result.stdout
            row = records[0]
            assert row["completed_ops"] > 0 and row["clients"] == 6
            assert row["group"] == 4 and row["value_bytes"] == 256
            assert row["attempted_ops"] == sum(row[k] for k in
                ("completed_ops", "late_ops", "busy_ops", "too_large_ops"))
            assert row["completed_ops"] == 4 * sum(row["group_histogram"])
            print(json.dumps({k: v for k, v in row.items() if k != "group_histogram"}), flush=True)
        elif args.model_rounds:
            model_scenario(addrs, args.model_rounds, args.model_seed)
        else:
            scenario(addrs, not args.skip_pressure,
                     (lambda i: stop(processes[i])) if args.crash_one else None)
        if args.peer_planes:
            for log in logs:
                log.flush()
                assert "EXPERIMENT peer_planes=1" in Path(log.name).read_text()
        if args.repack_ops:
            for log in logs:
                log.flush()
            assert any("rabia_canonical_repack first" in Path(log.name).read_text()
                       for log in logs), "repack path not reached"
        for i in range(1 if args.crash_one else 0, args.replicas):
            assert processes[i].poll() is None, f"replica {i} stopped"
    except BaseException:
        for process in processes:
            stop(process)
        for log in logs:
            log.flush()
            path = Path(log.name)
            print(f"=== {path} ===\n{path.read_text(errors='replace')[-12000:]}", flush=True)
        raise
    finally:
        for process in processes:
            stop(process)
        for log in logs:
            log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replicas", type=int, choices=[3, 5], default=3)
    parser.add_argument("--lanes", type=int, choices=[1, 2, 4, 8, 16, 32, 64], default=1)
    parser.add_argument("--cargo", default="cargo")
    parser.add_argument("--binary", type=Path, help="existing exact-revision release lib test binary")
    parser.add_argument("--out", type=Path, help="new directory for local fixture logs")
    parser.add_argument("--remote-config", type=Path, help="already-running fresh private fixture")
    parser.add_argument("--skip-pressure", action="store_true", help="nondefault reply budget")
    parser.add_argument("--encoder-slots", type=int, default=0)
    parser.add_argument("--peer-planes", action="store_true",
                        help="isolated peer transport connections")
    parser.add_argument("--repack-ops", type=int, default=0,
                        help="opt-in inline repack operation cap")
    parser.add_argument("--native-load", action="store_true", help="CI native-client child scenario")
    parser.add_argument("--value-pool-mib", type=int, default=0,
                        help="opt-in local decoded backing domain")
    parser.add_argument("--model-rounds", type=int, default=0,
                        help="seeded sequential model groups on a fresh cluster")
    parser.add_argument("--model-seed", type=int, default=20261217)
    parser.add_argument("--crash-one", action="store_true", help="local majority-mode test only")
    args = parser.parse_args()
    if not 0 <= args.repack_ops <= 128 or (args.repack_ops and args.encoder_slots):
        parser.error("repack requires inline encoding and 0..128 operation cap")
    if not 0 <= args.encoder_slots <= 4096:
        parser.error("encoder slots outside bounded test range")
    if not 0 <= args.value_pool_mib <= 2048:
        parser.error("value pool outside bounded test range")
    if not 0 <= args.model_rounds <= 4096:
        parser.error("model rounds outside bounded test range")
    if args.model_rounds and (args.native_load or args.crash_one or args.remote_config):
        parser.error("model scenario requires a fresh local fixture without crash")
    if args.native_load and (args.crash_one or args.remote_config or args.replicas != 3):
        parser.error("native load smoke requires three local replicas without crash")
    if args.remote_config:
        if args.crash_one or args.out or args.binary or args.value_pool_mib or args.encoder_slots:
            parser.error("remote mode does not launch, kill or collect remote processes")
        scenario(addresses(args.remote_config), not args.skip_pressure)
    elif args.out:
        args.out.mkdir(parents=True, exist_ok=False)
        local(args, args.out)
    else:
        with tempfile.TemporaryDirectory(prefix="rabia-canonical-") as tmp:
            local(args, Path(tmp))


if __name__ == "__main__":
    main()
