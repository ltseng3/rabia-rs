#!/usr/bin/env python3
"""Run the new multi-client-process driver against actual three TCP replicas."""
import json
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import time

ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"experiments"))
from metrics import summarize

def main(replicas):
    socks=[socket.socket() for _ in range(2*replicas)]
    for s in socks: s.bind(("127.0.0.1",0))
    ports=[s.getsockname()[1] for s in socks]
    for s in socks: s.close()
    with tempfile.TemporaryDirectory() as tmp:
        p=pathlib.Path(tmp)
        conf=p/"cluster.conf"
        conf.write_text("903128\n123\n"+"".join(f"127.0.0.1:{ports[2*i]} 127.0.0.1:{ports[2*i+1]}\n" for i in range(replicas)))
        env=dict(os.environ,RABIA_PIPELINE_LANES="4",RABIA_CONSENSUS_WORKERS="2",
                 RABIA_CONSENSUS_BATCH="4",RABIA_PEER_BATCH="16")
        files=[(p/f"r{i}.log").open("w") for i in range(replicas)]
        procs=[]; drivers=[]
        try:
            for i in range(replicas):
                procs.append(subprocess.Popen([ROOT/"target/debug/rabia-server",conf,str(i)],env=env,stdout=files[i],stderr=files[i]))
            deadline=time.monotonic()+10
            for port in ports[1::2]:
                while True:
                    if any(x.poll() is not None for x in procs): raise RuntimeError("server stopped")
                    try:
                        with socket.create_connection(("127.0.0.1",port),timeout=.2): break
                    except OSError:
                        if time.monotonic()>deadline: raise
                        time.sleep(.02)
            gate=p/"start.json"
            for node,offset in [(6,0),(7,3)]:
                cfg=dict(node=node,trial_id="smoke",offset=offset,clients=3,
                         addresses=[["127.0.0.1",port] for port in ports[1::2]],
                         seed=10,keys=64,write_pct=50,transport_batch=4,
                         warmup_seconds=1,duration_seconds=1,drain_gap_seconds=1,request_timeout=5)
                path=p/f"client{node}.json"
                path.write_text(json.dumps(cfg))
                drivers.append(subprocess.Popen([sys.executable,ROOT/"experiments/client.py",path,gate],
                                                stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True))
            # Launch sufficiently far into the future that both processes see the gate.
            gate.write_text(json.dumps({"start_ns":time.time_ns()+2_000_000_000}))
            records=[]
            for d in drivers:
                out,err=d.communicate(timeout=20)
                assert d.returncode==0,(out,err)
                records.append(json.loads(next(l[7:] for l in out.splitlines() if l.startswith("RESULT "))))
            result=summarize(dict(duration_seconds=1),records,{6:3,7:3},"smoke")
            assert result["completed"]>0
            assert all(x.poll() is None for x in procs)
            print("PASS: multi-process CloudLab workload driver, real TCP, replicas=",replicas,"pooled latency",result)
        finally:
            for d in drivers+procs:
                if d.poll() is None: d.terminate()
            for d in drivers+procs:
                try: d.wait(timeout=3)
                except subprocess.TimeoutExpired: d.kill(); d.wait()
            for f in files: f.close()
            for i in range(replicas):
                print(f"replica{i}:",(p/f"r{i}.log").read_text()[-2000:])
if __name__=="__main__":
    main(3)
    main(5)
