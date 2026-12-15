#!/usr/bin/env python3
"""Real TCP regression: majority progress during a temporary process pause."""
import argparse
import os
import pathlib
import re
import signal
import socket
import subprocess
import tempfile
import time

from persistent_smoke import SERVER, group_frame, req, result

def main(*, batch128=False):
    sockets=[socket.socket() for _ in range(6)]
    try:
        for s in sockets:
            s.bind(("127.0.0.1",0))
        ports=[s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()
    with tempfile.TemporaryDirectory() as tmp:
        folder=pathlib.Path(tmp)
        config=folder/"cluster.conf"
        config.write_text("87001\n42\n"+"".join(
            f"127.0.0.1:{ports[2*i]} 127.0.0.1:{ports[2*i+1]}\n" for i in range(3)))
        paths=[folder/f"node{i}.log" for i in range(3)]
        logs=[p.open("w") for p in paths]
        env=dict(os.environ,RABIA_PIPELINE_LANES="4",RABIA_PIPELINE_ROUNDS="2",
                 RABIA_CONSENSUS_WORKERS="1",RABIA_CONSENSUS_BATCH="128" if batch128 else "1",
                 RABIA_BATCH_WAIT_US="100000" if batch128 else "0",
                 RABIA_QUEUE_CAPACITY="256",RABIA_STATS="1")
        procs=[subprocess.Popen([SERVER,config,str(i)],env=env,stdout=logs[i],stderr=logs[i]) for i in range(3)]
        def call(i,payload):
            with socket.create_connection(("127.0.0.1",ports[2*i+1]),timeout=15) as s:
                s.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
                s.sendall(payload)
                return result(s)
        def sample(i):
            rows=[dict((k,int(v)) for k,v in re.findall(r"(\w+)=(\d+)",line))
                  for line in paths[i].read_text(errors="replace").splitlines()
                  if line.startswith("rabia_stats ")]
            return rows[-1] if rows else {}
        def wait(predicate,timeout):
            end=time.monotonic()+timeout
            while time.monotonic()<end:
                assert all(p.poll() is None for p in procs)
                rows=[sample(i) for i in range(3)]
                if predicate(rows):
                    return rows
                time.sleep(.1)
            raise AssertionError(f"convergence timeout: {rows}")
        paused=False
        try:
            end=time.monotonic()+10
            for port in ports[1::2]:
                while True:
                    assert all(p.poll() is None for p in procs)
                    try:
                        with socket.create_connection(("127.0.0.1",port),timeout=.2):
                            break
                    except OSError:
                        if time.monotonic()>end:
                            raise
                        time.sleep(.02)
            assert call(0,req(200,1,1,9,0)) is None
            initial=wait(lambda rows: all(r.get("executed")==1 for r in rows),10)
            # Pausing (not crashing/restarting) leaves the replica's volatile
            # history intact but prevents it from processing TCP data.
            procs[2].send_signal(signal.SIGSTOP)
            paused=True
            if batch128:
                address = ("127.0.0.1", ports[1])
                with (socket.create_connection(address, timeout=15) as a,
                      socket.create_connection(address, timeout=15) as b):
                    for s, key in ((a, 10), (b, 11)):
                        s.sendall(group_frame([req(key, seq, 1, key, seq) for seq in range(1, 65)]))
                    for s in (a, b):
                        assert [result(s) for _ in range(64)] == [None, *range(1, 64)]
                executed = 129
            else:
                for seq in range(2,322):
                    assert call(0,req(200,seq,1,9,seq))==(0 if seq==2 else seq-1)
                executed = 321
            rows=wait(lambda rows: all(r.get("executed")==executed for r in rows[:2]),10)
            assert rows[2].get("executed")==initial[2]["executed"]
            if batch128:
                assert rows[0]["full_batches"] == 1
                assert rows[0]["submitted_batches"] == 2
            procs[2].send_signal(signal.SIGCONT)
            paused=False
            # No fresh client requests while waiting for convergence.
            rows=wait(lambda rows: all(r.get("executed")==executed for r in rows)
                      and len({r.get("applied") for r in rows})==1
                      and all(r.get("future_buffered")==0 for r in rows),30)
            if batch128:
                assert call(2, req(201, 1, 0, 10)) == 64
                assert call(2, req(201, 2, 0, 11)) == 64
                print("PASS: one 128-operation decision from two transport groups, recovered after pause")
            else:
                assert call(2,req(201,1,0,9))==321
            print("PASS: healthy majority progressed during pause; resumed replica caught up without new requests",rows)
        finally:
            if paused:
                procs[2].send_signal(signal.SIGCONT)
            for p in procs:
                if p.poll() is None:
                    p.terminate()
            for p in procs:
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
            for log in logs:
                log.close()
            for p in paths:
                print(p.name,p.read_text(errors="replace")[-3000:])

if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch128", action="store_true", help="catch up a full 128-operation decision")
    main(batch128=parser.parse_args().batch128)
