#!/usr/bin/env python3
"""Run the multi-client-process driver against real TCP replicas."""
import argparse
import csv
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
from metrics import protocol_samples, summarize
from profile_summary import STAGES, collect_profile

def main(replicas, *, lanes, workers, batch, group, rate=0, wait_us=0, client_cores=1, profile=False, binary=False):
    socks=[socket.socket() for _ in range(2*replicas)]
    for s in socks: s.bind(("127.0.0.1",0))
    ports=[s.getsockname()[1] for s in socks]
    for s in socks: s.close()
    with tempfile.TemporaryDirectory() as tmp:
        p=pathlib.Path(tmp)
        conf=p/"cluster.conf"
        conf.write_text("903128\n123\n"+"".join(f"127.0.0.1:{ports[2*i]} 127.0.0.1:{ports[2*i+1]}\n" for i in range(replicas)))
        env=dict(os.environ, RABIA_PIPELINE_LANES=str(lanes), RABIA_CONSENSUS_WORKERS=str(workers),
                 RABIA_CONSENSUS_BATCH=str(batch), RABIA_PEER_BATCH="16",
                 RABIA_BATCH_WAIT_US=str(wait_us))
        duration = 3 if profile else 1
        if binary:
            env["RABIA_STATS"] = "1"
        sources = {i: p / f"replica{i}" for i in range(replicas)}
        files=[(p/f"r{i}.log").open("w") for i in range(replicas)]
        procs=[]; drivers=[]
        try:
            for i in range(replicas):
                argv = [ROOT/"target/debug/rabia-server", conf, str(i)]
                if profile:
                    sources[i].mkdir()
                    env["RABIA_PROFILE"] = "1"
                    argv = [sys.executable, ROOT/"experiments/profile_run.py", sources[i], *argv]
                procs.append(subprocess.Popen(argv, env=env, stdout=files[i], stderr=files[i]))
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
                         seed=10,keys=64,write_pct=50,transport_batch=group,
                         warmup_seconds=1,duration_seconds=duration,drain_gap_seconds=1,request_timeout=5,
                         offered_ops_s=rate,host_offer_rate=rate//2,client_cores=client_cores,
                         client_protocol="binary" if binary else "scalar",key_bytes=16,value_bytes=256)
                path=p/f"client{node}.json"
                path.write_text(json.dumps(cfg))
                drivers.append(subprocess.Popen([sys.executable,ROOT/"experiments/client.py",path,gate],
                                                stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True))
            # Launch sufficiently far into the future that both processes see the gate.
            start = time.time_ns() + 2_000_000_000
            begin = start + 2_000_000_000
            if profile:
                for source in sources.values():
                    window = source / "profile-window.json"
                    temporary = window.with_suffix(".tmp")
                    temporary.write_text(json.dumps(dict(begin_ns=begin, duration_ns=duration * 10**9)))
                    temporary.rename(window)
            gate.write_text(json.dumps({"start_ns": start}))
            records=[]
            for d in drivers:
                out,err=d.communicate(timeout=20)
                assert d.returncode==0,(out,err)
                records.append(json.loads(next(l[7:] for l in out.splitlines() if l.startswith("RESULT "))))
            result=summarize(dict(duration_seconds=duration, offered_ops_s=rate, total_clients=6,
                                  transport_batch=group),
                             records, {6:3,7:3}, "smoke")
            assert result["completed"]>0
            if binary:
                assert result["sent_wire_bytes_s"] > result["ops_per_second"] * 20
                assert result["received_wire_bytes_s"] > result["ops_per_second"] * 4
                assert result["p999_ms"] >= result["p99_ms"]
                samples = [sample for i in range(replicas)
                           for sample in protocol_samples((p / f"r{i}.log").read_text())]
                assert any(s.get("binary_combined_batches", 0) > 0 for s in samples), samples
            if client_cores > 1:
                assert all(len(r["worker_cpu_seconds"]) == client_cores for r in records)
            if rate and group > 1:
                assert result["sent_ops_s"] > result["sent_groups_s"] > 0
            assert all(x.poll() is None for x in procs)
            if profile:
                deadline = time.monotonic() + 3
                while not all((source / "profile-complete").exists() for source in sources.values()):
                    assert time.monotonic() < deadline, "replica profiler did not finish"
                    time.sleep(.02)
                samples = [dict(node=i, **sample) for i in sources
                           for sample in protocol_samples((p / f"r{i}.log").read_text())]
                if batch > group:
                    full = {i: max(s["full_batches"] for s in samples if s["node"] == i) for i in sources}
                    assert all(full.values()), full
                    assert result["unknown"] == result["rejected"] == 0, result
                    print(f"PASS: full {batch}-operation consensus batches from {group}-operation client groups", full)
                for i in sources:
                    work = [s for s in samples if s["node"] == i and
                            {"batch_decodes", "batch_decode_reuses", "pending_batches_examined"} <= s.keys()]
                    assert work and max(s["batch_decodes"] for s in work) > 0, (i, work)
                    assert max(s["pending_batches_examined"] for s in work) == 0, (i, work)
                if env.get("RABIA_BATCH_SPREADER") == "1":
                    assert sum(max(s["spreader_released"] for s in samples if s["node"] == i) for i in sources) > 0
                    assert sum(max(s["spreader_acks"] for s in samples if s["node"] == i) for i in sources) > 0
                for i in sources:
                    trace = (p / f"r{i}.log").read_text()
                    assert "rabia_decision replica=" in trace
                assert any("rabia_proposal slot=" in (p / f"r{i}.log").read_text() for i in sources)
                errors = collect_profile(p, sources, samples, begin, duration * 10**9)
                assert not errors, errors
                queues = list(csv.DictReader((p / "profile-queues.csv").read_text().splitlines()))
                assert {(int(r["node"]), r["handoff"]) for r in queues} == {
                    (i, stage) for i in sources for stage in STAGES
                }, queues
                assert all(int(r["observations"]) > 0 for r in queues), queues
                threads = list(csv.DictReader((p / "profile-threads.csv").read_text().splitlines()))
                assert {int(r["node"]) for r in threads if r["thread"] == "rabia-reply"} == set(sources), threads
                print((p / "profile.txt").read_text(), end="")
            print(f"PASS: real TCP workload, replicas={replicas}, lanes={lanes}, workers={workers}, "
                  f"batch={batch}, group={group}, offer={rate}, client_cores={client_cores}", result)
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch64", action="store_true",
                        help="compare 32 and 64 consensus operations with group 64 on three replicas")
    parser.add_argument("--batch128", action="store_true",
                        help="verify full 128-operation consensus batches formed from group 64")
    parser.add_argument("--open-loop", action="store_true",
                        help="run fixed-rate single requests with server-side coalescing")
    parser.add_argument("--open-throughput", action="store_true",
                        help="exercise group 64 with multiple load-generator processes")
    parser.add_argument("--profile", action="store_true", help="collect timed thread and queue profiles over TCP")
    parser.add_argument("--binary", action="store_true", help="exercise native RC01 groups")
    args = parser.parse_args()
    if args.binary:
        main(3, lanes=4, workers=2, batch=16, group=8, rate=1600, client_cores=2,
             wait_us=40_000, binary=True)
    elif args.batch128:
        main(3, lanes=4, workers=2, batch=128, group=64, rate=12800,
             wait_us=50_000, client_cores=2, profile=True)
    elif args.profile:
        main(3, lanes=4, workers=2, batch=64, group=64, rate=6400, client_cores=2, profile=True)
    elif args.open_throughput:
        main(3, lanes=4, workers=2, batch=64, group=64, rate=6400, client_cores=2)
    elif args.open_loop:
        main(3, lanes=4, workers=2, batch=4, group=1, rate=2000, wait_us=1000)
    elif args.batch64:
        for batch in (32, 64):
            main(3, lanes=64, workers=4, batch=batch, group=64)
    else:
        main(3, lanes=4, workers=2, batch=4, group=4)
        main(5, lanes=4, workers=2, batch=4, group=4)
