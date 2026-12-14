#!/usr/bin/env python3
"""Real TCP regression: majority progress during a temporary process pause."""
import os
import pathlib
import re
import signal
import socket
import subprocess
import tempfile
import time

from persistent_smoke import SERVER, req, result

def main():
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
                 RABIA_CONSENSUS_WORKERS="1",RABIA_CONSENSUS_BATCH="1",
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
            for seq in range(2,322):
                assert call(0,req(200,seq,1,9,seq))==(0 if seq==2 else seq-1)
            rows=wait(lambda rows: all(r.get("executed")==321 for r in rows[:2]),10)
            assert rows[2].get("executed")==initial[2]["executed"]
            procs[2].send_signal(signal.SIGCONT)
            paused=False
            # No fresh client requests while waiting for convergence.
            rows=wait(lambda rows: all(r.get("executed")==321 for r in rows)
                      and len({r.get("applied") for r in rows})==1
                      and all(r.get("future_buffered")==0 for r in rows),30)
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
    main()
