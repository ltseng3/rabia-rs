#!/usr/bin/env python3
"""Persistent and batch sessions against real release/debug server processes."""
import os
import pathlib
import socket
import struct
import subprocess
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
SERVER = ROOT / "target/debug/rabia-server"
REQ = struct.Struct(">BQQQHBIQ")

def frame(b):
    return struct.pack(">H", len(b)) + b

def req(client, seq, op, key, value=0):
    return frame(REQ.pack(0, client, seq, 0, 0, op, key, value))

def receive(s, n):
    b = bytearray()
    while len(b) < n:
        p = s.recv(n-len(b))
        if not p:
            raise EOFError("truncated response")
        b.extend(p)
    return bytes(b)

def result(s):
    n = struct.unpack(">H", receive(s, 2))[0]
    b = receive(s, n)
    if b == b"\x00":
        return None
    if b == b"\x02":
        return "conflict"
    assert len(b) == 9 and b[0] == 1, b
    return struct.unpack(">Q", b[1:])[0]

def group_frame(requests):
    return frame(struct.pack(">BH", 6, len(requests))) + b"".join(requests)

def group(s, requests):
    s.sendall(group_frame(requests))
    return [result(s) for _ in requests]

def main():
    reservations = [socket.socket() for _ in range(6)]
    try:
        for s in reservations:
            s.bind(("127.0.0.1", 0))
        ports = [s.getsockname()[1] for s in reservations]
    finally:
        for s in reservations:
            s.close()
    with tempfile.TemporaryDirectory() as tmp:
        config = pathlib.Path(tmp)/"cluster.conf"
        config.write_text("987654\n42\n" + "".join(
            f"127.0.0.1:{ports[2*i]} 127.0.0.1:{ports[2*i+1]}\n" for i in range(3)))
        batch_size = os.environ.get("RABIA_CONSENSUS_BATCH", "32")
        env = dict(os.environ, RABIA_PEER_BATCH="8", RABIA_CONSENSUS_BATCH=batch_size, RABIA_STATS="1", RABIA_CLIENT_WORKERS="2", RABIA_PEER_WORKERS="2", RABIA_APP_WINDOW="1", RABIA_PIPELINE_LANES=os.environ.get("RABIA_PIPELINE_LANES","1"), RABIA_CONSENSUS_WORKERS=os.environ.get("RABIA_CONSENSUS_WORKERS","1"))
        procs = [subprocess.Popen([SERVER,config,str(i)],env=env) for i in range(3)]
        try:
            def connect(i):
                end = time.monotonic()+10
                while True:
                    try:
                        s = socket.create_connection(("127.0.0.1",ports[2*i+1]),timeout=1)
                        s.settimeout(15)
                        s.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
                        return s
                    except OSError:
                        if time.monotonic()>end or any(p.poll() is not None for p in procs if p is not procs[0]):
                            raise
                        time.sleep(.05)
            with connect(0) as a, connect(1) as b, connect(2) as c:
                a.sendall(req(1,1,1,7,100))
                assert result(a) is None
                a.sendall(req(1,2,0,7))
                assert result(a)==100
                assert group(b,[req(2,1,0,7), req(2,2,1,8,200)])==[100,None]
                assert group(c,[req(3,1,0,8), req(3,2,0,7)])==[200,100]
                assert group(b,[req(2,2,1,8,200),req(2,2,1,8,999)])==[200,200]
                # A truncated/invalid group must not admit its valid prefix.
                with connect(1) as malformed:
                    malformed.sendall(frame(struct.pack(">BH",6,2))+req(5,1,1,9,999)+frame(b"\xff"))
                    assert malformed.recv(1)==b""
                c.sendall(req(3,3,0,9))
                assert result(c) is None
                with connect(1) as oversized:
                    oversized.sendall(frame(struct.pack(">BH",6,65)))
                    assert oversized.recv(1)==b""
                if batch_size == "64":
                    writes = [req(6, i, 1, 10, i) for i in range(1, 65)]
                    expected = [None, *range(1, 64)]
                    assert group(a, writes) == expected
                procs[0].kill()
                procs[0].wait(timeout=5)
                assert group(c,[req(3,4,1,7,101),req(3,5,0,8)])==[100,999]
                b.sendall(req(2,3,0,7))
                assert result(b)==101
                if batch_size == "64":
                    assert group(b, writes) == [64, *range(1, 64)]
                    c.sendall(req(7, 1, 0, 10))
                    assert result(c) == 64
                    print("PASS: 64 ordered writes in one group and fresh resubmission after a crash")
            assert all(p.poll() is None for p in procs[1:])
            print("PASS: persistent sessions, bounded client groups, peer write coalescing, malformed group rejection, retry and crash")
        finally:
            for p in procs:
                if p.poll() is None:
                    p.terminate()
            for p in procs:
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
if __name__=="__main__":
    main()
