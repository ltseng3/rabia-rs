#!/usr/bin/env python3
"""CloudLab controller; topology, suite, deployment, trials, collection."""
from __future__ import annotations
import argparse
import asyncio
import csv
import datetime as dt
import itertools
import json
import os
import pathlib
import re
import secrets
import shlex
import socket
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from cluster import Remote, Topology
from metrics import summarize, protocol_samples, queue_drops
from client import FMT, frame

ROOT = pathlib.Path(__file__).resolve().parents[1]
Q = shlex.quote

def parallel(nodes, fn):
    with ThreadPoolExecutor(max_workers=max(1, len(nodes))) as pool:
        return list(pool.map(fn, nodes))

def integer(suite, key, lo, hi):
    v = suite[key]
    if type(v) is not int or not lo <= v <= hi:
        raise ValueError(f"{key} must be integer {lo}..{hi}")
    return v

def cases(suite, topo):
    for key, lo, hi in [
        ("server_cores",1,256), ("client_cores",1,1), ("client_workers",1,64),
        ("peer_workers",1,64), ("peer_batch",1,64), ("pipeline_rounds",1,64),
        ("app_window",1,4096), ("keys",1,2**32), ("write_pct",0,100),
        ("warmup_seconds",0,60), ("duration_seconds",1,60),
        ("drain_gap_seconds",1,20), ("request_timeout",1,30),
        ("repetitions",1,100), ("seed",0,2**63),
    ]:
        integer(suite,key,lo,hi)
    keys = ("pipeline_lanes","consensus_workers","consensus_batches","transport_batches","total_clients")
    for key, lo, hi in zip(keys, (1,1,1,0,len(topo.clients)), (64,64,32,64,4096)):
        values = suite[key]
        if not isinstance(values,list) or not values or any(type(v) is not int or not lo<=v<=hi for v in values) or len(set(values))!=len(values):
            raise ValueError(f"{key} must be a nonempty distinct integer list in {lo}..{hi}")
    out=[]
    for lanes,workers,cb,batch,clients,repeat in itertools.product(
        *(suite[k] for k in keys), range(suite["repetitions"])):
        if workers>lanes or cb>max(1,batch):
            continue
        if ((clients+len(topo.replicas)-1)//len(topo.replicas))*max(1,batch)>4096:
            raise ValueError("maximum in-flight requests per replica exceeds 4096 waiters")
        out.append(dict(replicas=len(topo.replicas),client_hosts=len(topo.clients),
            pipeline_lanes=lanes,consensus_workers=workers,consensus_batch=cb,
            transport_batch=batch,total_clients=clients,inflight=clients*max(1,batch),
            repeat=repeat,**{k:suite[k] for k in (
                "server_cores","client_cores","client_workers","peer_workers","peer_batch",
                "pipeline_rounds","app_window","keys","write_pct","warmup_seconds",
                "duration_seconds","drain_gap_seconds","request_timeout","seed")}))
    if not out:
        raise ValueError("no compatible cases")
    return out

def client_plan(topo, total):
    base, extra = divmod(total,len(topo.clients))
    offset=0
    result={}
    for i,n in enumerate(topo.clients):
        count=base+(i<extra)
        result[n]=(offset,count)
        offset+=count
    return result

def server_env(case):
    return {f"RABIA_{key}":str(case[field]) for key,field in (
        ("PIPELINE_LANES","pipeline_lanes"),("CONSENSUS_WORKERS","consensus_workers"),
        ("CONSENSUS_BATCH","consensus_batch"),("PIPELINE_ROUNDS","pipeline_rounds"),
        ("CLIENT_WORKERS","client_workers"),("PEER_WORKERS","peer_workers"),
        ("PEER_BATCH","peer_batch"),("APP_WINDOW","app_window"))} | {"RABIA_STATS":"1"}

def put(remote,node,path,content):
    remote.command(node,f"printf %s {Q(content)} > {Q(path+'.tmp')} && mv {Q(path+'.tmp')} {Q(path)}")

def start_node(remote,node,folder,argv,watchdog):
    command=shlex.join(["timeout","--signal=TERM","--kill-after=5s",str(watchdog),*argv])
    remote.command(node,f"mkdir -p {Q(folder)} && (nohup {command} > {Q(folder+'/node.log')} 2>&1 < /dev/null & echo $! > {Q(folder+'/pid')})")

def stop_node(remote,node,folder):
    # No killall/pkill. The unique absolute trial path must occur in the
    # watchdog's command line; a recycled PID with different args is ignored.
    script=("import pathlib,os,signal,sys,time\n"
            "p=pathlib.Path(sys.argv[1]); token=str(p).encode()+b'/'\n"
            "if (p/'pid').exists():\n"
            " pid=int((p/'pid').read_text()); c=pathlib.Path(f'/proc/{pid}/cmdline')\n"
            " def ours():\n"
            "  try: return any(token in a for a in c.read_bytes().split(b'\\0'))\n"
            "  except FileNotFoundError: return False\n"
            " if ours():\n"
            "  try: os.kill(pid,signal.SIGTERM)\n"
            "  except ProcessLookupError: pass\n"
            "  deadline=time.monotonic()+8\n"
            "  while ours() and time.monotonic()<deadline: time.sleep(.05)\n"
            "  if ours(): raise RuntimeError('trial watchdog did not exit')\n")
    remote.command(node,shlex.join(["python3","-c",script,folder]))

def status(remote,node,folder):
    log,pid=Q(folder+"/node.log"),Q(folder+"/pid")
    return remote.command(node,
        f"if test -f {log} && grep -q '^ERROR ' {log}; then grep -m 1 '^ERROR ' {log}; "
        f"elif test -f {log} && grep -q '^RESULT ' {log}; then echo RESULT; "
        f"elif ! test -f {pid} || ! kill -0 \"$(cat {pid})\" 2>/dev/null; then echo EXITED; "
        f"elif test -f {log} && grep -q '^READY$' {log}; then echo READY; else echo RUNNING; fi").strip()

def wait_for(remote, nodes, folder, token, timeout, servers=()):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        statuses=parallel(tuple(nodes)+tuple(servers),lambda n: (n,status(remote,n,folder)))
        for node,s in statuses:
            if s=="EXITED" or s.startswith("ERROR "):
                raise RuntimeError(f"node {node.id}: {s}")
        if all(s==token for n,s in statuses if n in nodes):
            return
        time.sleep(.2)
    raise TimeoutError(f"waiting for {token}")

def physical_cores(remote,node):
    code=("import os,subprocess,json\n"
          "a=os.sched_getaffinity(0); d={}\n"
          "for l in subprocess.check_output(['lscpu','-p=CPU,CORE,SOCKET'],text=True).splitlines():\n"
          " if not l.startswith('#') and l.strip():\n"
          "  c,k,s=map(int,l.split(','))\n"
          "  if c in a: d.setdefault((s,k),c)\n"
          "print(json.dumps(list(d.values())))")
    return json.loads(remote.command(node,shlex.join(["python3","-c",code])))

def preflight(remote,topo,suite,output):
    def check(node):
        ips=json.loads(remote.command(node,"ip -j address"))
        if not any(a.get("local")==node.tcp_ip for dev in ips for a in dev.get("addr_info",[])):
            raise ValueError(f"node {node.id}: {node.tcp_ip} not assigned locally (controller/SSH mapping?)")
        info=dict(hostname=remote.command(node,"hostname").strip(),
                  boot_id=remote.command(node,"cat /proc/sys/kernel/random/boot_id").strip(),
                  cpu_info=remote.command(node,"lscpu"),
                  uname=remote.command(node,"uname -a").strip(),
                  interfaces=ips)
        if node.role!="controller":
            cores=physical_cores(remote,node)
            width=suite["server_cores"] if node.role=="replica" else suite["client_cores"]
            if len(cores)<width:
                raise ValueError(f"node {node.id}: need {width} physical cores")
            info["cpus"]=cores[:width]
            remote.command(node,"python3 -c 'import sys; assert sys.version_info >= (3, 11)' && command -v timeout && command -v taskset && command -v rsync")
        if node.role=="replica":
            # The peer handshake checks the sender's source IP.
            for other in topo.replicas:
                if other!=node.id:
                    route=json.loads(remote.command(node,"ip -j route get "+Q(topo.by_id(other).tcp_ip)))
                    if route[0].get("prefsrc",route[0].get("src"))!=node.tcp_ip:
                        raise ValueError(f"node {node.id}: wrong source address for peer {other}")
            code=("import socket,sys\n"
                  "for port in sys.argv[2:]:\n"
                  " with socket.socket() as s:\n"
                  "  s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)\n"
                  "  s.bind((sys.argv[1],int(port)))")
            remote.command(node,shlex.join(["python3","-c",code,node.tcp_ip,str(topo.peer_port),str(topo.client_port)]))
            info["rust"]=remote.command(node,"\"$HOME/.cargo/bin/rustc\" +1.99.1 --version && \"$HOME/.cargo/bin/cargo\" +1.99.1 --version")
        return node.id,info
    inventory=dict(parallel(topo.nodes,check))
    if len({x["boot_id"] for x in inventory.values()})!=len(inventory):
        raise ValueError("topology maps multiple entries to the same booted machine")
    (output/"inventory.json").write_text(json.dumps(inventory,indent=2)+"\n")
    return inventory

def clock_check(remote,nodes,tolerance_ms):
    # The remote timestamp was obtained somewhere inside the measured RPC.
    # Keep the narrowest interval; require the entire offset interval within
    # tolerance, not merely its midpoint.
    def sample(node):
        best=None
        for _ in range(3):
            t0=time.time_ns()
            remote_ns=int(remote.command(node,"date +%s%N").strip())
            t1=time.time_ns()
            lo,hi=remote_ns-t1,remote_ns-t0
            if best is None or hi-lo<best[1]-best[0]:
                best=(lo,hi)
        if max(abs(best[0]),abs(best[1]))>tolerance_ms*1e6:
            raise ValueError(f"node {node.id}: clock/RPC offset interval {best} ns exceeds {tolerance_ms} ms; check time sync")
        return node.id,list(best)
    return dict(parallel(nodes,sample))

async def probe_all(topo):
    # Real ordered GETs, not just a TCP listen check. IDs are disjoint
    # from measured clients. Retry startup only, with the same exact ID.
    async def probe(i,node):
        deadline=time.monotonic()+35
        while time.monotonic()<deadline:
            writer=None
            try:
                async with asyncio.timeout(5):
                    reader,writer=await asyncio.open_connection(node.tcp_ip,topo.client_port)
                    writer.write(frame(FMT.pack(0,2**64-1-i,1,0,0,0,0,0)))
                    await writer.drain()
                    if await reader.readexactly(3)!=b"\x00\x01\x00":
                        raise ValueError("startup GET did not return None")
                    return
            except (OSError,TimeoutError,asyncio.IncompleteReadError):
                await asyncio.sleep(.2)
            finally:
                if writer:
                    writer.close()
        raise TimeoutError(f"replica {node.id}: ordered startup GET failed")
    await asyncio.gather(*(probe(i,topo.by_id(n)) for i,n in enumerate(topo.replicas)))

def run_case(remote,topo,case,remote_dir,output,inventory,tolerance):
    trial_id=uuid.uuid4().hex
    name=(f"p{case['pipeline_lanes']}-w{case['consensus_workers']}-cb{case['consensus_batch']}"
          f"-b{case['transport_batch']}-c{case['total_clients']}-r{case['repeat']}")
    result_dir=output/name
    result_dir.mkdir()
    folder=remote_dir+"/runs/"+trial_id
    nodes=topo.active()
    servers=tuple(topo.by_id(n) for n in topo.replicas)
    clients=tuple(topo.by_id(n) for n in topo.clients)
    plan=client_plan(topo,case["total_clients"])
    conf=topo.config(secrets.randbits(64),case["seed"]+case["repeat"])
    (result_dir/"cluster.conf").write_text(conf)
    manifest=dict(case=case,trial_id=trial_id,remote_folder=folder,valid=False,
                  client_plan=plan,errors=[],collection_errors=[])
    watchdog=180+case["warmup_seconds"]+case["duration_seconds"]+case["drain_gap_seconds"]+case["request_timeout"]
    def pin(node):
        return ["taskset","-c",",".join(map(str,inventory[node.id]["cpus"]))]
    try:
        def start_server(node):
            remote.command(node,"mkdir -p "+Q(folder))
            put(remote,node,folder+"/cluster.conf",conf)
            argv=[*pin(node),"env",*[f"{k}={v}" for k,v in server_env(case).items()],
                  remote_dir+"/target/release/rabia-server",folder+"/cluster.conf",str(topo.replicas.index(node.id))]
            start_node(remote,node,folder,argv,watchdog)
        parallel(servers,start_server)
        asyncio.run(probe_all(topo))
        def start_client(node):
            offset,count=plan[node.id]
            cfg=dict(case,node=node.id,trial_id=trial_id,offset=offset,clients=count,
                     addresses=[[topo.by_id(n).tcp_ip,topo.client_port] for n in topo.replicas],
                     seed=case["seed"]+case["repeat"]*1000003)
            remote.command(node,"mkdir -p "+Q(folder))
            put(remote,node,folder+"/client.json",json.dumps(cfg))
            start_node(remote,node,folder,[*pin(node),"python3",remote_dir+"/experiments/client.py",
                       folder+"/client.json",folder+"/start.json"],watchdog)
        parallel(clients,start_client)
        wait_for(remote,clients,folder,"READY",25,servers)
        manifest["clock_offset_bounds_ns"]=clock_check(remote,clients,tolerance)
        start=time.time_ns()+5_000_000_000
        manifest["start_ns"]=start
        parallel(clients,lambda n:put(remote,n,folder+"/start.json",json.dumps({"start_ns":start})))
        wait_for(remote,clients,folder,"RESULT",10+case["warmup_seconds"]+case["duration_seconds"]+
                 case["drain_gap_seconds"]+case["request_timeout"],servers)
        # Verify replicas are still live at end of client workload.
        for n,s in parallel(servers,lambda n:(n,status(remote,n,folder))):
            if s!="RUNNING":
                raise RuntimeError(f"replica {n.id} ended unexpectedly: {s}")
        manifest["valid"]=True
    except Exception as exc:
        manifest["errors"].append(f"{type(exc).__name__}: {exc}")
    finally:
        def cleanup(node):
            try:
                stop_node(remote,node,folder)
            except Exception as exc:
                return f"node {node.id} cleanup: {exc}"
            return None
        manifest["errors"].extend(x for x in parallel(nodes,cleanup) if x)
        # Cleanup is completed before copying the final logs or starting another trial.
        def collect(node):
            try:
                remote.collect(node,folder+"/node.log",result_dir/f"node-{node.id}.log")
            except Exception as exc:
                return f"node {node.id}: {exc}"
            return None
        manifest["collection_errors"].extend(x for x in parallel(nodes,collect) if x)
        try:
            records=[]
            protocol=[]
            drops={}
            for n in nodes:
                log=(result_dir/f"node-{n.id}.log").read_text(errors="replace")
                if any(line.startswith("ERROR ") for line in log.splitlines()):
                    raise RuntimeError(f"node {n.id} reported error")
                if n.role=="client":
                    found=[json.loads(line[7:]) for line in log.splitlines() if line.startswith("RESULT ")]
                    if len(found)!=1:
                        raise ValueError(f"node {n.id}: expected one RESULT")
                    records.extend(found)
                else:
                    protocol.extend(dict(node=n.id,sample=i,**s) for i,s in enumerate(protocol_samples(log)))
                    drops[n.id]=queue_drops(log)
            (result_dir/"client-results.json").write_text(json.dumps(records)+"\n")
            if protocol:
                fields=list(dict.fromkeys(k for r in protocol for k in r))
                with (result_dir/"protocol-samples.csv").open("w",newline="") as f:
                    w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(protocol)
            summary=summarize(case,records,{n:c for n,(_,c) in plan.items()},trial_id)
            summary["reported_drops"]=sum(drops.values())
            r0=[s for s in protocol if s["node"]==topo.replicas[0]]
            if r0 and all(k in r0[-1] for k in ("installed","empty","batch_entries","nonempty","local_fast","local_decisions","peak_buffered","merged","applied")):
                s=r0[-1]
                summary.update(sampled_r0_slots=s.get("installed",0),
                    sampled_r0_empty_pct=100*s.get("empty",0)/max(1,s.get("installed",0)),
                    sampled_r0_mean_batch=s.get("batch_entries",0)/max(1,s.get("nonempty",0)),
                    sampled_r0_local_fast_pct=100*s.get("local_fast",0)/max(1,s.get("local_decisions",0)),
                    sampled_r0_peak_buffered=s.get("peak_buffered",0),
                    sampled_r0_merged=s.get("merged",0),sampled_r0_applied=s.get("applied",0))
            manifest["reported_drops_by_node"]=drops
            manifest["summary"]=summary
        except Exception as exc:
            manifest["errors"].append(f"collection/validation: {exc}")
        if manifest["errors"] or manifest["collection_errors"] or "summary" not in manifest:
            manifest["valid"]=False
        (result_dir/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
    if not manifest["valid"]:
        return dict(**case,status="FAILED",error="; ".join(manifest["errors"]+manifest["collection_errors"]))
    return manifest["summary"]

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--topology",type=pathlib.Path,default=ROOT/"experiments/topologies/apt8_three_matched.json")
    p.add_argument("--suite",type=pathlib.Path,default=ROOT/"experiments/suites/quick.json")
    p.add_argument("--ssh-user")
    p.add_argument("--identity")
    p.add_argument("--remote-dir")
    p.add_argument("--out",type=pathlib.Path)
    p.add_argument("--dry-run",action="store_true")
    p.add_argument("--smoke",action="store_true")
    p.add_argument("--max-trials",type=int)
    p.add_argument("--repetitions",type=int)
    p.add_argument("--duration-seconds",type=int)
    p.add_argument("--warmup-seconds",type=int)
    p.add_argument("--total-clients",type=int)
    p.add_argument("--clock-tolerance-ms",type=int,default=100)
    a=p.parse_args()
    topo=Topology.load(a.topology)
    suite=json.loads(a.suite.read_text())
    for k in ("repetitions","duration_seconds","warmup_seconds"):
        if getattr(a,k) is not None: suite[k]=getattr(a,k)
    if a.total_clients is not None: suite["total_clients"]=[a.total_clients]
    if a.smoke:
        suite.update(pipeline_lanes=[4],consensus_workers=[1],consensus_batches=[4],
                     transport_batches=[4],total_clients=[len(topo.clients)*2],
                     repetitions=1,warmup_seconds=1,duration_seconds=3)
    plan=cases(suite,topo)
    if a.max_trials is not None:
        if a.max_trials<1: raise ValueError("max-trials must be positive")
        plan=plan[:a.max_trials]
    if not 1<=a.clock_tolerance_ms<=1000: raise ValueError("invalid clock tolerance")
    print(f"PLAN replicas={topo.replicas} clients={topo.clients} controller={topo.controller_node_id} trials={len(plan)}",flush=True)
    if a.dry_run:
        for case in plan: print(json.dumps(case),flush=True)
        return 0
    commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip()
    subprocess.run(["git","diff","HEAD","--quiet"],cwd=ROOT,check=True)
    stamp=dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:8]
    output=(a.out or ROOT/"results"/stamp).resolve()
    output.mkdir(parents=True)
    remote_dir=a.remote_dir or f"/tmp/rabia-{commit[:12]}-{stamp}"
    if not re.fullmatch(r"/tmp/rabia-[A-Za-z0-9_.-]+",remote_dir):
        raise ValueError("remote-dir must be a single /tmp/rabia-* directory")
    remote=Remote(a.ssh_user or topo.ssh_user,a.identity,local_node_id=topo.controller_node_id)
    (output/"suite.json").write_text(json.dumps(suite,indent=2)+"\n")
    (output/"topology.json").write_text(a.topology.read_text())
    (output/"source.json").write_text(json.dumps(dict(commit=commit,remote_dir=remote_dir,controller=topo.controller_node_id),indent=2)+"\n")
    print("PREFLIGHT",flush=True)
    inventory=preflight(remote,topo,suite,output)
    # Deploy a committed source snapshot, never rsync credentials or
    # untracked data from the checkout. No --delete and no remote git auth.
    print("DEPLOY",flush=True)
    parallel(topo.active(),lambda n:remote.command(n,"mkdir "+Q(remote_dir)))
    with tempfile.TemporaryDirectory() as tmp:
        archive=pathlib.Path(tmp)/"source.tar"
        with archive.open("wb") as f:
            subprocess.run(["git","archive",commit],cwd=ROOT,stdout=f,check=True)
        source=pathlib.Path(tmp)/"source";source.mkdir()
        subprocess.run(["tar","-xf",str(archive),"-C",str(source)],check=True)
        parallel(topo.active(),lambda n:remote.deploy(n,source,remote_dir))
    print("BUILD",flush=True)
    def build(n):
        command=f"cd {Q(remote_dir)} && \"$HOME/.cargo/bin/cargo\" +1.99.1 build --locked --release --bin rabia-server"
        log=remote.command(n,command+" 2>&1",timeout=900)
        (output/f"build-{n.id}.log").write_text(log)
        checksum=remote.command(n,"sha256sum "+Q(remote_dir+"/target/release/rabia-server")).split()[0]
        return n.id,checksum
    hashes=dict(parallel(tuple(topo.by_id(n) for n in topo.replicas),build))
    (output/"binary-hashes.json").write_text(json.dumps(hashes,indent=2)+"\n")
    fields=list(plan[0])+["status","completed","ops_per_second","p50_ms","p95_ms","p99_ms","late","reads","writes",
                         "min_client_ops_s","max_client_ops_s","max_client_cpu_seconds","max_start_late_ms","max_drain_ms","reported_drops","sampled_r0_slots","sampled_r0_empty_pct",
                         "sampled_r0_mean_batch","sampled_r0_local_fast_pct","sampled_r0_peak_buffered",
                         "sampled_r0_merged","sampled_r0_applied","error"]
    failures=0
    with (output/"summary.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();f.flush()
        for case in plan:
            row=run_case(remote,topo,case,remote_dir,output,inventory,a.clock_tolerance_ms)
            w.writerow(row);f.flush()
            print("METRICS",json.dumps(row),flush=True)
            if row["status"]!="OK":
                failures+=1
                # Do not continue with possibly surviving server processes.
                break
    print("OUTPUT",output,flush=True)
    return int(failures>0)

if __name__=="__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("ERROR",exc,file=sys.stderr)
        sys.exit(1)
