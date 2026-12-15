#!/usr/bin/env python3
"""Exercise a genuinely idle earlier lane and cross-lane retry semantics."""
import argparse
import concurrent.futures
import os
import pathlib
import re
import socket
import subprocess
import tempfile
import time

from persistent_smoke import SERVER, req, result

def main(*, idle_proposals=True):
    sockets = [socket.socket() for _ in range(6)]
    try:
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        ports = [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()
    with tempfile.TemporaryDirectory() as temp:
        directory = pathlib.Path(temp)
        config = directory / "cluster.conf"
        config.write_text("88999\n123\n" + "".join(
            f"127.0.0.1:{ports[2*i]} 127.0.0.1:{ports[2*i+1]}\n" for i in range(3)))
        paths = [directory / f"replica{i}.log" for i in range(3)]
        logs = [p.open("w") for p in paths]
        env = dict(os.environ, RABIA_PIPELINE_LANES="4", RABIA_CONSENSUS_WORKERS="2",
                   RABIA_PIPELINE_ROUNDS="1", RABIA_CONSENSUS_BATCH="1",
                   RABIA_APP_WINDOW="1", RABIA_STATS="1",
                   RABIA_IDLE_PROPOSALS=str(int(idle_proposals)))
        procs = [subprocess.Popen([SERVER, config, str(i)], env=env, stdout=logs[i], stderr=logs[i])
                 for i in range(3)]
        def call(i, payload):
            with socket.create_connection(("127.0.0.1", ports[2*i+1]), timeout=15) as s:
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                s.sendall(payload)
                return result(s)
        def samples(i):
            return [{k:int(v) for k,v in re.findall(r"(\w+)=(\d+)", line)}
                    for line in paths[i].read_text(errors="replace").splitlines()
                    if line.startswith("rabia_stats ")]
        try:
            end = time.monotonic() + 10
            for port in ports[1::2]:
                while True:
                    assert all(p.poll() is None for p in procs)
                    try:
                        with socket.create_connection(("127.0.0.1",port), timeout=.2):
                            break
                    except OSError:
                        if time.monotonic()>end: raise
                        time.sleep(.02)
            # Proxy 2's first batch maps to lane 2 / global slot 2.
            # Lanes 0 and 1 have no client work at all.
            if not idle_proposals:
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    later = pool.submit(call, 2, req(100, 1, 1, 9, 123))
                    end = time.monotonic() + 8
                    while True:
                        stats = [samples(i) for i in range(3)]
                        assert not later.done()
                        assert all(p.poll() is None for p in procs)
                        if all(x and x[-1]["demand"] == 3 and x[-1]["merged"] == 0 for x in stats):
                            break
                        assert time.monotonic() < end, stats
                        time.sleep(.1)
                    assert all(x[-1]["idle"] == 0 and x[-1]["executed"] == 0 for x in stats)
                    assert call(0, req(101, 1, 0, 9)) is None
                    assert call(1, req(102, 1, 0, 9)) is None
                    assert later.result(timeout=5) is None
                assert call(2, req(103, 1, 0, 9)) == 123
                print("PASS: a real gap blocks later replies until earlier lanes receive real work")
                return
            assert call(2,req(100,1,1,9,123)) is None
            end = time.monotonic()+8
            while True:
                assert all(p.poll() is None for p in procs)
                stats = [samples(i) for i in range(3)]
                if all(len(x)>=2 and x[-1].get("applied")==3 and x[-2].get("applied")==3 for x in stats):
                    break
                assert time.monotonic()<end, stats
                time.sleep(.1)
            for x in stats:
                # Demand must stop at the last nonempty decision. No phantom
                # client operation, no extra slot while quiescent.
                assert x[-1]["merged"]==3 and x[-1]["idle"]==2, x
                assert x[-1]["executed"]==1, x
            procs[2].kill()
            procs[2].wait(timeout=5)
            assert call(0,req(100,1,1,9,123)) ==123  # fresh submission on another lane
            assert call(1,req(100,1,1,9,999))==123
            assert call(0,req(101,1,0,9))==999
            print("PASS: idle earlier lanes agree no-ops, bounded window, quiescence and fresh cross-lane submissions after crash")
        finally:
            for p in procs:
                if p.poll() is None: p.terminate()
            for p in procs:
                try: p.wait(timeout=3)
                except subprocess.TimeoutExpired: p.kill(); p.wait()
            for log in logs: log.close()
            for p in paths:
                print(p.name, p.read_text(errors="replace")[-3000:])
if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-idle", action="store_true", help="exercise a blocked merge and deliver work to the missing lanes")
    main(idle_proposals=not parser.parse_args().no_idle)
