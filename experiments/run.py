#!/usr/bin/env python3
"""CloudLab controller; topology, suite, deployment, trials, collection."""
from __future__ import annotations
import argparse
import asyncio
import csv
import datetime as dt
import dataclasses
import itertools
import json
import pathlib
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from cluster import Remote, Topology, discover_ipoib
from bootstrap import TOOLCHAIN, bootstrap
from clock_sync import ClockCheckError, require_tolerance
from metrics import (BYTE_DIAGNOSTICS, CLIENT_BYTE_FIELDS, host_offer_rate, summarize,
                     protocol_samples, queue_drops, replica_summary)
from reporting import archive_path, archive_results, case_label, print_summary
from profile_summary import collect_profile
from deployment_cleanup import require_space, cleanup_collected
from client import BINARY_MAX_BODY, FMT, frame

ROOT = pathlib.Path(__file__).resolve().parents[1]
Q = shlex.quote
MAX_OFFERED_OPS_S = 2_200_000
MAX_CONSENSUS_BATCH = 128
_PEER_MAX_FRAME = BINARY_MAX_BODY + 62
_BYTE_SETTINGS = {
    "admission_bytes": (1, 32 * 1024**2),
    "retained_client_bytes": (BINARY_MAX_BODY + 192, 512 * 1024**2),
    "retained_peer_bytes": (BINARY_MAX_BODY + 192, 512 * 1024**2),
    "peer_queue_bytes": (_PEER_MAX_FRAME, None),
    "future_consensus_bytes_per_lane": (_PEER_MAX_FRAME, 4 * 1024**2),
    "catchup_page_bytes": (_PEER_MAX_FRAME - 9, 4 * 1024**2),
}

def parallel(nodes, fn):
    with ThreadPoolExecutor(max_workers=max(1, len(nodes))) as pool:
        return list(pool.map(fn, nodes))

def integer(suite, key, lo, hi):
    v = suite[key]
    if type(v) is not int or not lo <= v <= hi:
        raise ValueError(f"{key} must be integer {lo}..{hi}")
    return v

def cases(suite, topo):
    suite=dict(suite)
    suite.setdefault("queue_capacity", 65536)
    suite.setdefault("admission_operations", 32768)
    suite.setdefault("client_connections", 4096)
    suite.setdefault("batch_wait_us", [0])
    suite.setdefault("batch_spreader", [0])
    suite.setdefault("idle_grace_us", [0])
    suite.setdefault("idle_proposals", [1])
    suite.setdefault("weak_mvc_all", [0])
    suite.setdefault("recovery_interval_ms", [200])
    suite.setdefault("offered_ops_s", [0])
    suite.setdefault("send_lag_us", 5000)
    suite.setdefault("profile", False)
    if type(suite["profile"]) is not bool:
        raise ValueError("profile must be a boolean")
    for key, lo, hi in [
        ("server_cores",1,256), ("client_cores",1,16), ("send_lag_us",1,1000000), ("client_workers",1,64),
        ("peer_workers",1,64), ("peer_batch",1,64), ("pipeline_rounds",1,64),
        ("admission_operations",1,262144), ("client_connections",1,262144),
        ("app_window",1,4096), ("queue_capacity",1,262144), ("keys",1,2**32), ("write_pct",0,100),
        ("warmup_seconds",0,60), ("duration_seconds",1,60),
        ("drain_gap_seconds",1,20), ("request_timeout",1,30),
        ("repetitions",1,100), ("seed",0,2**63),
    ]:
        integer(suite,key,lo,hi)
    suite.setdefault("v16_point_bench", 0)
    integer(suite, "v16_point_bench", 0, 1)
    suite.setdefault("v16_sample_every", 0)
    integer(suite, "v16_sample_every", 0, 65536)
    suite.setdefault("v16_pool_snapshot", 0)
    integer(suite, "v16_pool_snapshot", 0, 1)
    suite.setdefault("client_protocol", "scalar")
    suite.setdefault("key_bytes", 4)
    suite.setdefault("value_bytes", 8)
    integer(suite, "key_bytes", 1, 65536)
    integer(suite, "value_bytes", 0, 65536)
    if suite["v16_point_bench"] and (suite["key_bytes"] > 64 or suite["value_bytes"] > 4096):
        raise ValueError("V16 point benchmark requires keys <= 64 and values <= 4096 bytes")
    if suite["client_protocol"] == "scalar":
        if (suite["key_bytes"], suite["value_bytes"]) != (4, 8):
            raise ValueError("scalar protocol requires four-byte keys and eight-byte values")
    elif suite["client_protocol"] == "binary":
        if (suite["keys"] - 1).bit_length() > 8 * suite["key_bytes"]:
            raise ValueError("key population exceeds key width")
    else:
        raise ValueError("client_protocol must be scalar or binary")
    suite.setdefault("binary_batch_target_bytes", 256 * 1024)
    integer(suite, "binary_batch_target_bytes", 1, BINARY_MAX_BODY)
    for key, (minimum, default) in _BYTE_SETTINGS.items():
        if default is None:
            default = min(64 * 1024**2, max(minimum, (suite["queue_capacity"] + suite["peer_batch"]) * 3751))
        suite.setdefault(key, default)
        integer(suite, key, minimum, 2 * 1024**3)
    keys = ("pipeline_lanes","consensus_workers","consensus_batches","transport_batches",
            "total_clients","batch_wait_us","offered_ops_s","batch_spreader")
    for key, lo, hi in zip((*keys, "idle_grace_us", "idle_proposals", "weak_mvc_all", "recovery_interval_ms"),
                           (1,1,1,0,len(topo.clients),0,0,0,0,0,0,1),
                           (64,64,MAX_CONSENSUS_BATCH,64,4096,100000,MAX_OFFERED_OPS_S,1,100000,1,1,60000), strict=True):
        values = suite[key]
        if not isinstance(values,list) or not values or any(type(v) is not int or not lo<=v<=hi for v in values) or len(set(values))!=len(values):
            raise ValueError(f"{key} must be a nonempty distinct integer list in {lo}..{hi}")
    if any(suite["offered_ops_s"]) and 0 in suite["transport_batches"]:
        raise ValueError("open-loop runs require persistent transport groups of size 1..64")
    if suite["client_protocol"] == "binary":
        entry_bytes = 5 + suite["key_bytes"] + (4 + suite["value_bytes"] if suite["write_pct"] else 0)
        if 1 + max(1, *suite["transport_batches"]) * entry_bytes > BINARY_MAX_BODY:
            raise ValueError("a binary transport group could exceed the RC01 body limit")
    out=[]
    modes = suite["idle_proposals"]
    paired_modes = [(repeat, mode) for repeat in range(suite["repetitions"])
                    for mode in (modes if repeat % 2 == 0 else reversed(modes))]
    for lanes,workers,cb,batch,clients,wait,rate,spreader,(repeat,mode),delay,all_members,recovery_ms in itertools.product(
        *(suite[k] for k in keys), paired_modes, suite["idle_grace_us"],
        suite["weak_mvc_all"], suite["recovery_interval_ms"]):
        if workers>lanes:
            continue
        targets=target_plan(topo,clients)
        loads=[sum(t.count(i) for t in targets.values()) for i in range(len(topo.replicas))]
        out.append(dict(replicas=len(topo.replicas),client_hosts=len(topo.clients),
            pipeline_lanes=lanes,consensus_workers=workers,consensus_batch=cb,
            transport_batch=batch,total_clients=clients,inflight=clients*max(1,batch),
            batch_wait_us=wait,offered_ops_s=rate,batch_spreader=spreader,idle_grace_us=delay,idle_proposals=mode,
            weak_mvc_all=all_members,recovery_interval_ms=recovery_ms,
            repeat=repeat,max_inflight_per_replica=max(loads)*max(1,batch),**{k:suite[k] for k in (
                "server_cores","client_cores","client_workers","peer_workers","peer_batch",
                "pipeline_rounds","app_window","queue_capacity","admission_operations","client_connections",
                "keys","write_pct","warmup_seconds","send_lag_us",
                "duration_seconds","drain_gap_seconds","request_timeout","seed","profile",
                "client_protocol","key_bytes","value_bytes","binary_batch_target_bytes","v16_point_bench","v16_sample_every","v16_pool_snapshot",*_BYTE_SETTINGS)}))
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

def target_plan(topo,total):
    """Deterministic least-loaded remote target; never use a colocated server."""
    plan=client_plan(topo,total)
    targets={n:[] for n in topo.clients}
    loads=[0]*len(topo.replicas)
    for i in range(max(count for _,count in plan.values())):
        for n,(offset,count) in plan.items():
            if i>=count:
                continue
            allowed=[j for j,rep in enumerate(topo.replicas) if rep!=n]
            j=min(allowed,key=lambda j:(loads[j],(j-offset-i)%len(loads)))
            targets[n].append(j)
            loads[j]+=1
    return targets

def server_env(case):
    settings = {f"RABIA_{key}":str(case[field]) for key,field in (
        ("PIPELINE_LANES","pipeline_lanes"),("CONSENSUS_WORKERS","consensus_workers"),
        ("CONSENSUS_BATCH","consensus_batch"),("PIPELINE_ROUNDS","pipeline_rounds"),
        ("CLIENT_WORKERS","client_workers"),("PEER_WORKERS","peer_workers"),
        ("PEER_BATCH","peer_batch"),("APP_WINDOW","app_window"),("QUEUE_CAPACITY","queue_capacity"),
        ("ADMISSION_OPERATIONS","admission_operations"),("CLIENT_CONNECTIONS","client_connections"),
        ("BATCH_WAIT_US","batch_wait_us"))} | {"RABIA_STATS":"1"}
    settings["RABIA_V16_POINT_BENCH"] = str(case.get("v16_point_bench", 0))
    settings["RABIA_V16_SAMPLE_EVERY"] = str(case.get("v16_sample_every", 0))
    settings["RABIA_V16_POOL_SNAPSHOT"] = str(case.get("v16_pool_snapshot", 0))
    settings["RABIA_BATCH_SPREADER"] = str(case.get("batch_spreader", 0))
    settings["RABIA_IDLE_GRACE_US"] = str(case.get("idle_grace_us", 0))
    settings["RABIA_IDLE_PROPOSALS"] = str(case.get("idle_proposals", 1))
    settings["RABIA_WEAK_MVC_ALL"] = str(case.get("weak_mvc_all", 0))
    settings["RABIA_RECOVERY_INTERVAL_MS"] = str(case.get("recovery_interval_ms", 200))
    for key in _BYTE_SETTINGS:
        if key in case:
            settings["RABIA_" + key.upper()] = str(case[key])
    if "binary_batch_target_bytes" in case:
        settings["RABIA_BINARY_BATCH_TARGET_BYTES"] = str(case["binary_batch_target_bytes"])
    if case.get("profile"):
        settings["RABIA_PROFILE"] = "1"
    return settings

def put(remote,node,path,content):
    remote.command(node,f"printf %s {Q(content)} > {Q(path+'.tmp')} && mv {Q(path+'.tmp')} {Q(path)}")

def start_node(remote,node,folder,argv,watchdog):
    command=shlex.join(["timeout","--signal=TERM","--kill-after=5s",str(watchdog),*argv])
    # The supervisor publishes the watchdog's exit status atomically, only
    # after the process has exited and closed its output. Status polling
    # transfers tiny tokens, never full logs or RESULT records.
    supervisor=(f"{command} & child=$!; printf '%s\\n' \"$child\" > {Q(folder+'/pid.tmp')}; "
                f"mv {Q(folder+'/pid.tmp')} {Q(folder+'/pid')}; wait \"$child\"; rc=$?; "
                f"printf '%s\\n' \"$rc\" > {Q(folder+'/exit.tmp')}; mv {Q(folder+'/exit.tmp')} {Q(folder+'/exit')}")
    remote.command(node,f"mkdir -p {Q(folder)} && touch {Q(folder+'/launch')} && (nohup bash -c {Q(supervisor)} "
        f"> {Q(folder+'/node.log')} 2>&1 < /dev/null & "
        f"for i in $(seq 1 100); do test -f {Q(folder+'/pid')} && exit 0; sleep .02; done; exit 1)")

def stop_node(remote,node,folder):
    # No killall/pkill. The unique absolute trial path must occur in the
    # watchdog's command line; a recycled PID with different args is ignored.
    script=("import pathlib,os,signal,sys,time\n"
            "p=pathlib.Path(sys.argv[1]); token=str(p).encode()+b'/'\n"
            "if (p/'launch').exists() and not (p/'pid').exists():\n"
            " raise RuntimeError('launch attempted but missing watchdog PID')\n"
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
            "  if ours(): raise RuntimeError('trial watchdog did not exit')\n"
            " deadline=time.monotonic()+3\n"
            " while not (p/'exit').exists() and time.monotonic()<deadline: time.sleep(.05)\n"
            " if not (p/'exit').exists(): raise RuntimeError('missing supervisor exit status')\n")
    remote.command(node,shlex.join(["python3","-c",script,folder]))

def status(remote,node,folder):
    log,pid,ex=map(Q,(folder+"/node.log",folder+"/pid",folder+"/exit"))
    return remote.command(node,
        f"if test -f {ex}; then "
        f"if test \"$(cat {ex})\" = 0 && grep -q '^RESULT ' {log}; then echo RESULT; "
        f"else echo EXITED; fi; "
        f"elif test -f {log} && grep -q '^ERROR ' {log}; then echo ERROR; "
        f"elif ! test -f {pid}; then echo PENDING; "
        f"elif test -f {log} && grep -q '^READY$' {log}; then echo READY; else echo RUNNING; fi").strip()

def wait_for(remote, nodes, folder, token, timeout, servers=()):
    deadline=time.monotonic()+timeout
    participants=[(n,"client") for n in nodes]+[(n,"server") for n in servers]
    while time.monotonic()<deadline:
        statuses=parallel(participants,lambda x: (x,status(remote,x[0],folder+"/"+x[1])))
        for (node,role),s in statuses:
            if s in ("EXITED","ERROR"):
                raise RuntimeError(f"node {node.id}/{role}: {s}")
            if role=="server" and s!="RUNNING":
                raise RuntimeError(f"node {node.id}/server: {s}")
        if all(s==token for (_,role),s in statuses if role=="client"):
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

def resolve_topologies(remote,topologies):
    # The supplied public hostnames are for management. Discover actual
    # IPoIB addresses on each host; never infer address suffix from node ID.
    nodes=tuple({n.id:n for t in topologies for n in t.nodes}.values())
    def resolve(n):
        if n.tcp_ip!="auto":
            return n.id,n.tcp_ip
        try:
            return n.id,discover_ipoib(json.loads(remote.command(n,"ip -j address")))
        except ValueError as exc:
            raise ValueError(f"node {n.id} ({n.ssh_host}): {exc}") from exc
    ips=dict(parallel(nodes,resolve))
    if len(set(ips.values()))!=len(ips):
        raise ValueError("duplicate discovered TCP IPs")
    return [dataclasses.replace(t,nodes=tuple(dataclasses.replace(n,tcp_ip=ips[n.id]) for n in t.nodes)) for t in topologies]

def preflight(remote,topologies,suite,output):
    nodes=tuple({n.id:n for t in topologies for n in t.nodes}.values())
    replica_ids={i for t in topologies for i in t.replicas}
    client_ids={i for t in topologies for i in t.clients}
    def check(node):
        ips=json.loads(remote.command(node,"ip -j address"))
        matching=[dev for dev in ips if "UP" in dev.get("flags",[]) and
                  any(a.get("family")=="inet" and a.get("local")==node.tcp_ip for a in dev.get("addr_info",[]))]
        if len(matching)!=1:
            raise ValueError(f"node {node.id}: {node.tcp_ip} must be assigned to exactly one UP interface (controller/SSH mapping?)")
        interface=matching[0]
        info=dict(hostname=remote.command(node,"hostname").strip(),
                  boot_id=remote.command(node,"cat /proc/sys/kernel/random/boot_id").strip(),
                  cpu_info=remote.command(node,"lscpu"),uname=remote.command(node,"uname -a").strip(),
                  interfaces=ips,tcp_ip=node.tcp_ip,ssh_host=node.ssh_host,
                  data_interface=interface["ifname"],data_link_type=interface.get("link_type","unknown"))
        if node.id in replica_ids or node.id in client_ids:
            cores=physical_cores(remote,node)
            # Reserve the same physical client core(s) across the whole sweep.
            # On nodes that ever host both roles, reserve both sets even in
            # the three-replica control.
            sw=suite["server_cores"] if node.id in replica_ids else 0
            cw=suite["client_cores"] if node.id in client_ids else 0
            if len(cores)<sw+cw:
                raise ValueError(f"node {node.id}: need {sw+cw} physical cores")
            info["server_cpus"]=cores[:sw]
            info["client_cpus"]=cores[sw:sw+cw]
            info["profile_cpus"]=cores[sw+cw:sw+cw+1]
            try:
                remote.command(node,"python3 -c 'import sys; assert sys.version_info >= (3, 11)' && command -v timeout && command -v taskset && command -v rsync")
            except RuntimeError as exc:
                raise RuntimeError(f"node {node.id}: missing system prerequisites; run experiments/run.py --setup with the same topology; {exc}") from exc
            # Verify both client and peer routes use the intended source IP.
            destinations={t.by_id(i).tcp_ip for t in topologies for i in t.replicas if i!=node.id}
            for dest in sorted(destinations):
                route=json.loads(remote.command(node,"ip -j route get "+Q(dest)))
                if (route[0].get("prefsrc",route[0].get("src"))!=node.tcp_ip
                        or route[0].get("dev")!=info["data_interface"]):
                    raise ValueError(f"node {node.id}: wrong source/interface for {dest}: {route[0]}")
        if node.id in replica_ids:
            ports=sorted({p for t in topologies if node.id in t.replicas for p in (t.peer_port,t.client_port)})
            code=("import socket,sys\n"
                  "for port in sys.argv[2:]:\n"
                  " with socket.socket() as s:\n"
                  "  s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)\n"
                  "  s.bind((sys.argv[1],int(port)))")
            remote.command(node,shlex.join(["python3","-c",code,node.tcp_ip,*map(str,ports)]))
            try:
                info["rust"]=remote.command(node,f"\"$HOME/.cargo/bin/rustc\" {Q('+'+TOOLCHAIN)} --version && \"$HOME/.cargo/bin/cargo\" {Q('+'+TOOLCHAIN)} --version")
            except RuntimeError as exc:
                raise RuntimeError(f"node {node.id}: pinned Rust {TOOLCHAIN} unavailable; run experiments/run.py --setup with the same topology; {exc}") from exc
        return node.id,info
    inventory=dict(parallel(nodes,check))
    if len({x["boot_id"] for x in inventory.values()})!=len(inventory):
        raise ValueError("topology maps multiple entries to the same booted machine")
    (output/"inventory.json").write_text(json.dumps(inventory,indent=2)+"\n")
    return inventory

def clock_check(remote,nodes,tolerance_ms):
    def sample(node):
        try:
            bounds=remote.clock_bounds(node)
            require_tolerance(bounds,tolerance_ms)
        except (ClockCheckError,OSError) as exc:
            raise ClockCheckError(f"node {node.id} ({node.ssh_host}): {exc}") from exc
        return node.id,list(bounds)
    return dict(parallel(nodes,sample))

async def probe_all(topo):
    # Ordered GETs verify startup before measurement. Each probe attempt is
    # a fresh read, so a startup retry has no write side effects.
    async def probe(node):
        deadline=time.monotonic()+35
        while time.monotonic()<deadline:
            writer=None
            try:
                async with asyncio.timeout(5):
                    reader,writer=await asyncio.open_connection(node.tcp_ip,topo.client_port)
                    writer.write(frame(FMT.pack(7,0,0,0)))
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
    await asyncio.gather(*(probe(topo.by_id(n)) for n in topo.replicas))

def run_case(remote,topo,case,remote_dir,output,inventory,tolerance):
    """Run and drain one trial. Do NOT pull any result data here."""
    trial_id=uuid.uuid4().hex
    name=(f"n{case['replicas']}-p{case['pipeline_lanes']}-w{case['consensus_workers']}-cb{case['consensus_batch']}"
          f"-b{case['transport_batch']}-c{case['total_clients']}-wait{case['batch_wait_us']}"
          f"-offer{case['offered_ops_s']}-r{case['repeat']}")
    if case.get("batch_spreader"):
        name += "-spreader"
    if case.get("idle_grace_us"):
        name += f"-grace{case['idle_grace_us']}"
    if not case.get("idle_proposals", 1):
        name += "-no-idle"
    if case.get("weak_mvc_all", 0):
        name += "-alln"
    if case.get("recovery_interval_ms", 200) != 200:
        name += f"-recovery{case['recovery_interval_ms']}"
    result_dir=output/name
    result_dir.mkdir()
    folder=remote_dir+"/runs/"+trial_id
    servers=tuple(topo.by_id(n) for n in topo.replicas)
    clients=tuple(topo.by_id(n) for n in topo.clients)
    participants=[(n,"server") for n in servers]+[(n,"client") for n in clients]
    plan=client_plan(topo,case["total_clients"])
    targets=target_plan(topo,case["total_clients"])
    conf=topo.config(secrets.randbits(64),case["seed"]+case["repeat"])
    (result_dir/"cluster.conf").write_text(conf)
    manifest=dict(case=case,trial_id=trial_id,remote_folder=folder,valid=False,
                  client_plan=plan,client_targets=targets,errors=[],collection_errors=[],
                  cleanup_errors=[],execution_complete=False)
    manifest_path=result_dir/"manifest.json"
    manifest_path.write_text(json.dumps(manifest,indent=2)+"\n")
    watchdog=180+case["warmup_seconds"]+case["duration_seconds"]+case["drain_gap_seconds"]+case["request_timeout"]
    def pin(node,role):
        return ["taskset","-c",",".join(map(str,inventory[node.id][role+"_cpus"]))]
    try:
        def start_server(node):
            path=folder+"/server"
            remote.command(node,"mkdir -p "+Q(path))
            put(remote,node,path+"/cluster.conf",conf)
            argv=[*pin(node,"server"),"env",*[f"{k}={v}" for k,v in server_env(case).items()],
                  remote_dir+"/target/release/rabia-server",path+"/cluster.conf",str(topo.replicas.index(node.id))]
            if case["profile"]:
                sampler_pin = pin(node,"profile") if inventory[node.id]["profile_cpus"] else []
                argv = [*sampler_pin, "python3", remote_dir+"/experiments/profile_run.py", path, *argv]
            start_node(remote,node,path,argv,watchdog)
        parallel(servers,start_server)
        asyncio.run(probe_all(topo))
        def start_client(node):
            path=folder+"/client"
            offset,count=plan[node.id]
            cfg=dict(case,node=node.id,trial_id=trial_id,offset=offset,clients=count,targets=targets[node.id],
                     host_offer_rate=host_offer_rate(case, offset, count),
                     addresses=[[topo.by_id(n).tcp_ip,topo.client_port] for n in topo.replicas],
                     seed=case["seed"]+case["repeat"]*1000003)
            remote.command(node,"mkdir -p "+Q(path))
            put(remote,node,path+"/client.json",json.dumps(cfg))
            start_node(remote,node,path,[*pin(node,"client"),"python3",remote_dir+"/experiments/client.py",
                       path+"/client.json",path+"/start.json"],watchdog)
        parallel(clients,start_client)
        wait_for(remote,clients,folder,"READY",25,servers)
        clock_nodes = tuple(dict.fromkeys(clients + servers)) if case["profile"] else clients
        manifest["clock_offset_bounds_ns"]=clock_check(remote,clock_nodes,tolerance)
        start=time.time_ns()+5_000_000_000
        manifest["start_ns"]=start
        if case["profile"]:
            begin = start + (case["warmup_seconds"] + case["drain_gap_seconds"]) * 10**9
            gate = json.dumps(dict(begin_ns=begin, duration_ns=case["duration_seconds"] * 10**9))
            parallel(servers,lambda n:put(remote,n,folder+"/server/profile-window.json",gate))
        parallel(clients,lambda n:put(remote,n,folder+"/client/start.json",json.dumps({"start_ns":start})))
        wait_for(remote,clients,folder,"RESULT",10+case["warmup_seconds"]+case["duration_seconds"]+
                 case["drain_gap_seconds"]+case["request_timeout"],servers)
        # Every client watchdog has exited successfully, and every replica
        # was still live during that completion check.
        manifest["execution_complete"]=True
        if case["profile"]:
            marker = Q(folder+"/server/profile-complete")
            parallel(servers, lambda n: remote.command(n,
                f"timeout 3s sh -c {Q(f'while ! test -f {marker}; do sleep .05; done')}"))
    except Exception as exc:
        manifest["errors"].append(f"{type(exc).__name__}: {exc}")
        if isinstance(exc,ClockCheckError):
            manifest["abort_sweep"]=True
    finally:
        def cleanup(entry):
            node,role=entry
            try:
                stop_node(remote,node,folder+"/"+role)
            except Exception as exc:
                return f"node {node.id}/{role} cleanup: {exc}"
            return None
        manifest["cleanup_errors"].extend(x for x in parallel(participants,cleanup) if x)
        manifest_path.write_text(json.dumps(manifest,indent=2)+"\n")
    return result_dir,manifest

def collect_sweep(remote,nodes,remote_dir,output):
    """Called once, after all trial processes have completed or been stopped."""
    def collect(node):
        try:
            remote.collect_tree(node,remote_dir+"/runs",output/"raw"/f"node-{node.id}")
            return node.id,None
        except Exception as exc:
            return node.id,str(exc)
    return dict(parallel(nodes,collect))

def summarize_case(topo, result_dir, manifest, output, collection_errors):
    case = manifest["case"]
    trial_id = manifest["trial_id"]
    plan = client_plan(topo, case["total_clients"])
    participants = [(n, "server") for n in topo.replicas] + [(n, "client") for n in topo.clients]
    records, protocol, drops = [], [], {}
    for node in dict.fromkeys(topo.replicas + topo.clients):
        if collection_errors.get(node):
            manifest["collection_errors"].append(f"node {node}: {collection_errors[node]}")
    for node, role in participants:
        source = output / "raw" / f"node-{node}" / trial_id / role
        try:
            data = (source / "node.log").read_bytes()
            (result_dir / f"node-{node}-{role}.log").write_bytes(data)
            log = data.decode(errors="replace")
            lines = log.splitlines()
            errors = [line for line in lines if line.startswith("ERROR ")]
            if errors:
                manifest["errors"].append(f"node {node}/{role}: {errors[-1]}")
            if role == "server":
                samples = protocol_samples(log)
                if any(s.get("replica") != topo.replicas.index(node) for s in samples):
                    raise ValueError("wrong replica in stats")
                protocol.extend(dict(node=node, sample=i, **s) for i, s in enumerate(samples))
                drops[node] = queue_drops(log)
            else:
                if (source / "exit").read_text().strip() != "0":
                    raise ValueError("client did not exit successfully")
                found = [json.loads(line[7:]) for line in lines if line.startswith("RESULT ")]
                if len(found) != 1 or not isinstance(found[0], dict) or found[0].get("node") != node:
                    raise ValueError("expected one RESULT from this client host")
                records.append(found[0])
        except (OSError, ValueError, TypeError) as exc:
            # A missing client file must not erase another node's recovery evidence.
            manifest["collection_errors"].append(f"node {node}/{role}: {exc}")

    (result_dir / "client-results.json").write_text(json.dumps(records) + "\n")
    if protocol:
        fields = list(dict.fromkeys(k for row in protocol for k in row))
        with (result_dir / "protocol-samples.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            writer.writerows(protocol)
    manifest["reported_drops_by_node"] = drops
    diagnostics = replica_summary(topo.replicas, protocol, drops)
    client = None
    if manifest["execution_complete"] and not manifest["collection_errors"]:
        try:
            expected = {n: count for n, (_, count) in plan.items()}
            start = manifest["start_ns"] + (case["warmup_seconds"] + case["drain_gap_seconds"]) * 10**9
            if any(r["scheduled_measurement_ns"] != start for r in records):
                raise ValueError("client measurement window differs from controller schedule")
            client = summarize(case, records, expected, trial_id)
        except (KeyError, TypeError, ValueError, OverflowError, AttributeError) as exc:
            manifest["errors"].append(f"client validation: {exc}")
    if case.get("profile") and "start_ns" in manifest:
        sources = {n: output / "raw" / f"node-{n}" / trial_id / "server" for n in topo.replicas}
        begin = manifest["start_ns"] + (case["warmup_seconds"] + case["drain_gap_seconds"]) * 10**9
        manifest["errors"].extend(collect_profile(result_dir, sources, protocol, begin, case["duration_seconds"] * 10**9))
    failures = manifest["errors"] + manifest["cleanup_errors"] + manifest["collection_errors"]
    manifest["valid"] = client is not None and not failures
    if manifest["valid"]:
        row = {**client, **diagnostics}
    else:
        row = dict(**case, **diagnostics, status="FAILED", error="; ".join(failures) or "incomplete trial")
    manifest["summary"] = row
    (result_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return row

def execute_sweep(remote,topologies,plans,nodes,remote_dir,output,inventory,tolerance,fields):
    attempts=[]
    timing_failure=False
    selected=sum(map(len,plans))
    for t,cs in zip(topologies,plans):
        for case in cs:
            print(f"RUN {len(attempts)+1}/{selected}: {case_label(case)}",flush=True)
            result_dir,manifest=run_case(remote,t,case,remote_dir,output,inventory,tolerance)
            attempts.append((t,result_dir,manifest))
            print("COMPLETE" if manifest["execution_complete"] else "FAILED",result_dir.name,flush=True)
            if not manifest["execution_complete"]:
                for error in manifest.get("errors",[]): print("  "+error,flush=True)
            if manifest["cleanup_errors"]:
                # Do not start another trial or pull while any process might
                # still write. The watchdogs and remote raw files remain.
                print("ERROR cleanup uncertain; remote logs retained at",remote_dir,flush=True)
                return 1
            if manifest.get("abort_sweep"):
                print("ERROR timing prerequisite failed; stopping sweep after safe cleanup",flush=True)
                timing_failure=True
                break
        if timing_failure:
            break
    # Barrier across every selected case and every selected replica count.
    # No data transfer before reaching this point. A Ctrl-C leaves the raw
    # logs on the hosts rather than collecting a partial sweep as complete.
    print("COLLECT all completed trials from",len(nodes),"hosts",flush=True)
    collection_errors=collect_sweep(remote,nodes,remote_dir,output)
    failures=0
    rows=[]
    with (output/"summary.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
        for t,result_dir,manifest in attempts:
            row=summarize_case(t,result_dir,manifest,output,collection_errors)
            w.writerow(row);f.flush()
            rows.append(row)
            failures+=row["status"]!="OK"
    report = print_summary(rows, selected)
    (output / "summary.txt").write_text(report)
    for _, result_dir, _ in attempts:
        profile = result_dir / "profile.txt"
        if profile.is_file():
            print(f"\nREPLICA PROFILE  {result_dir.name}\n" + profile.read_text(), end="", flush=True)
    return max(failures,int(timing_failure))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    group=p.add_mutually_exclusive_group()
    group.add_argument("--topology",type=pathlib.Path)
    group.add_argument("--replicas",type=int,nargs="+",choices=(3,5),help="default: both 3 and 5")
    p.add_argument("--controller-node",type=int,help="override local controller node ID")
    p.add_argument("--suite",type=pathlib.Path,default=ROOT/"experiments/suites/quick.json")
    p.add_argument("--ssh-user")
    p.add_argument("--identity")
    p.add_argument("--remote-dir")
    p.add_argument("--out",type=pathlib.Path)
    p.add_argument("--dry-run",action="store_true")
    p.add_argument("--preflight-only",action="store_true",help="discover addresses and validate all hosts without deploying")
    p.add_argument("--setup",action="store_true",help="install missing Ubuntu/Debian packages and pinned Rust, run preflight, then exit")
    p.add_argument("--smoke",action="store_true")
    p.add_argument("--profile",action="store_true",help="sample replica threads and time queue handoffs")
    p.add_argument("--max-trials",type=int)
    p.add_argument("--repetitions",type=int)
    p.add_argument("--duration-seconds",type=int)
    p.add_argument("--warmup-seconds",type=int)
    p.add_argument("--total-clients",type=int)
    p.add_argument("--client-cores",type=int,help="client driver processes and physical cores per host")
    p.add_argument("--queue-capacity",type=int,help="bounded communication queue capacity (default 65536)")
    p.add_argument("--clock-tolerance-ms",type=int,default=100)
    a=p.parse_args()
    if a.setup and a.smoke:
        p.error("--setup installs prerequisites only; run --smoke separately")
    paths=[a.topology] if a.topology else [ROOT/"experiments/topologies"/f"apt5_{'three' if n==3 else 'five'}.json" for n in dict.fromkeys(a.replicas or [3,5])]
    topologies=[Topology.load(path) for path in paths]
    if a.controller_node is not None:
        for t in topologies: t.by_id(a.controller_node)
        topologies=[dataclasses.replace(t,controller_node_id=a.controller_node) for t in topologies]
    topo=topologies[0]
    suite=json.loads(a.suite.read_text())
    if a.profile: suite["profile"]=True
    for k in ("repetitions","duration_seconds","warmup_seconds","client_cores"):
        if getattr(a,k) is not None: suite[k]=getattr(a,k)
    if a.total_clients is not None: suite["total_clients"]=[a.total_clients]
    suite["queue_capacity"]=a.queue_capacity if a.queue_capacity is not None else suite.get("queue_capacity",65536)
    if a.smoke:
        suite.update(pipeline_lanes=[4],consensus_workers=[1],consensus_batches=[4],
                     transport_batches=[4],total_clients=[len(topo.clients)*2],
                     repetitions=1,warmup_seconds=1,duration_seconds=3,batch_wait_us=[0],offered_ops_s=[0])
    if a.max_trials is not None and a.max_trials<1:
        raise ValueError("max-trials must be positive")
    plans=[cases(suite,t)[:a.max_trials] for t in topologies]
    plan=[c for cases_ in plans for c in cases_]
    if not 1<=a.clock_tolerance_ms<=1000: raise ValueError("invalid clock tolerance")
    for t,cs in zip(topologies,plans):
        print(f"PLAN replicas={t.replicas} clients={t.clients} controller={t.controller_node_id} trials={len(cs)}",flush=True)
    if a.dry_run:
        if a.setup:
            print(f"SETUP PLAN (no SSH or installation): Rust {TOOLCHAIN} on replica hosts; missing system packages on active hosts/controller",flush=True)
        for case in plan: print(json.dumps(case),flush=True)
        return 0
    commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip()
    subprocess.run(["git","diff","HEAD","--quiet"],cwd=ROOT,check=True)
    stamp=dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:8]
    output=(a.out or ROOT/"results"/stamp).resolve()
    if not (a.setup or a.preflight_only):
        archive_path(output)  # Reject a name collision before contacting the hosts.
    output.mkdir(parents=True)
    remote_dir=a.remote_dir or f"/tmp/rabia-{commit[:12]}-{stamp}"
    if not re.fullmatch(r"/tmp/rabia-[A-Za-z0-9_.-]+",remote_dir):
        raise ValueError("remote-dir must be a single /tmp/rabia-* directory")
    remote=Remote(a.ssh_user or topo.ssh_user,a.identity,local_node_id=topo.controller_node_id)
    (output/"suite.json").write_text(json.dumps(suite,indent=2)+"\n")
    (output/"topology-requested.json").write_text(json.dumps([dataclasses.asdict(t) for t in topologies],indent=2)+"\n")
    (output/"source.json").write_text(json.dumps(dict(commit=commit,remote_dir=remote_dir,controller=topo.controller_node_id,ssh_user=remote.user,clock_tolerance_ms=a.clock_tolerance_ms),indent=2)+"\n")
    print("PREFLIGHT",flush=True)
    topologies=resolve_topologies(remote,topologies)
    (output/"topology.json").write_text(json.dumps([dataclasses.asdict(t) for t in topologies],indent=2)+"\n")
    if a.setup:
        # Before sudo, validate every management-to-data mapping, including
        # the local controller. No guess based on the machine hostname.
        setup_nodes=tuple({n.id:n for t in topologies for n in t.nodes}.values())
        def check_setup_host(n):
            info=json.loads(remote.command(n,"ip -j address"))
            if not any(a.get("family")=="inet" and a.get("local")==n.tcp_ip
                       for dev in info if "UP" in dev.get("flags",[]) for a in dev.get("addr_info",[])):
                raise ValueError(f"node {n.id}: {n.tcp_ip} not assigned to an UP interface; check controller/topology before setup")
            return remote.command(n,"cat /proc/sys/kernel/random/boot_id").strip()
        boots=parallel(setup_nodes,check_setup_host)
        if len(set(boots))!=len(boots):
            raise ValueError("topology maps multiple entries to the same machine")
        print("SETUP missing prerequisites and pinned Rust",flush=True)
        bootstrap(remote,topologies,output)
    inventory=preflight(remote,topologies,suite,output)
    nodes=tuple({n.id:n for t in topologies for n in t.active()}.values())
    replica_nodes=tuple({i:t.by_id(i) for t in topologies for i in t.replicas}.values())
    print("DATA NETWORK",json.dumps({n.id:{"ip":n.tcp_ip,"interface":inventory[n.id]["data_interface"],
        "link_type":inventory[n.id]["data_link_type"]} for n in nodes}),flush=True)
    client_nodes=tuple({i:t.by_id(i) for t in topologies for i in t.clients}.values())
    # Fail before expensive deployment/build on a sweep-wide prerequisite.
    initial_bounds=clock_check(remote,client_nodes,a.clock_tolerance_ms)
    (output/"clock-preflight.json").write_text(json.dumps(initial_bounds,indent=2)+"\n")
    print("CLOCK OFFSET BOUNDS NS",json.dumps(initial_bounds),flush=True)
    if a.preflight_only or a.setup:
        print("OUTPUT",output,flush=True)
        return 0
    # Deploy a committed source snapshot, never rsync credentials or
    # untracked data from the checkout. No --delete and no remote git auth.
    require_space(remote,nodes,output)
    print("DEPLOY",flush=True)
    parallel(nodes,lambda n:remote.command(n,"mkdir "+Q(remote_dir)+" && mkdir "+Q(remote_dir+"/runs")))
    with tempfile.TemporaryDirectory() as tmp:
        archive=pathlib.Path(tmp)/"source.tar"
        with archive.open("wb") as f:
            subprocess.run(["git","archive",commit],cwd=ROOT,stdout=f,check=True)
        source=pathlib.Path(tmp)/"source";source.mkdir()
        subprocess.run(["tar","-xf",str(archive),"-C",str(source)],check=True)
        parallel(nodes,lambda n:remote.deploy(n,source,remote_dir))
    print("BUILD",flush=True)
    def build(n):
        command=f"cd {Q(remote_dir)} && \"$HOME/.cargo/bin/cargo\" {Q('+'+TOOLCHAIN)} build --locked --release --bin rabia-server"
        log=remote.command(n,command+" 2>&1",timeout=900)
        (output/f"build-{n.id}.log").write_text(log)
        checksum=remote.command(n,"sha256sum "+Q(remote_dir+"/target/release/rabia-server")).split()[0]
        return n.id,checksum
    hashes=dict(parallel(replica_nodes,build))
    (output/"binary-hashes.json").write_text(json.dumps(hashes,indent=2)+"\n")
    fields=list(plan[0])+["status","completed","ops_per_second","p50_ms","p95_ms","p99_ms","late","reads","writes",
                         "min_client_ops_s","max_client_ops_s","max_client_cpu_seconds","max_start_late_ms","max_drain_ms","reported_drops","sampled_r0_slots","sampled_r0_empty_pct",
                         "sampled_r0_mean_batch","sampled_r0_local_fast_pct","sampled_r0_peak_buffered",
                         "sampled_r0_idle_pct","sampled_r0_mvc_empty_pct","sampled_r0_demand_gap",
                         "scheduled_ops_s","sent_ops_s","sent_groups_s","rejected_ops_s","unsent","unknown",
                         "pool_missed","pacing_missed","pre_send_failed","max_client_worker_cpu_seconds",
                         "max_dispatch_lag_ms","rejected","sampled_batch_size","sampled_batch_oldest_ms",
                         "sampled_full_batch_pct","sampled_reserved_ops","sampled_pending_batches","sampled_apply_lag",
                         "sampled_peak_reserved_ops","sampled_peak_pending_batches","sampled_peak_apply_lag",
                         "sampled_staged_batches","sampled_peak_staged_batches","sampled_spreader_acks",
                         "sampled_spreader_released","sampled_spreader_fetches",
                         "sampled_idle_grace_started","sampled_idle_grace_ready","sampled_idle_grace_early_ready",
                         "sampled_idle_grace_expired","sampled_idle_grace_learned",
                         "sampled_idle_grace_wait_us","sampled_idle_grace_overrun_us",
                         "sampled_batch_decodes","sampled_batch_decode_reuses","sampled_decision_decode_skips",
                         "sampled_future_consensus_received","sampled_future_consensus_retained",
                         "sampled_future_consensus_duplicates","sampled_future_consensus_dropped",
                         "sampled_future_consensus_replayed","sampled_future_consensus_superseded",
                         "sampled_future_consensus_buffered","sampled_peak_future_consensus_buffered",
                         "sampled_r0_merged","sampled_r0_applied","sampled_ingress_waits","sampled_outbound_drops","sampled_catchup_requests","sampled_catchup_decisions","sampled_max_future","sampled_applied_spread","error"]
    fields += [*CLIENT_BYTE_FIELDS, *(f"sampled_{k}" for k in BYTE_DIAGNOSTICS)]
    failures=execute_sweep(remote,topologies,plans,nodes,remote_dir,output,inventory,a.clock_tolerance_ms,fields)
    print("OUTPUT",output,flush=True)
    if (output/"summary.csv").is_file():
        archive_results(output,remote,topo.by_id(topo.controller_node_id))
        if failures == 0:
            cleanup_collected(remote,nodes,output,commit,len(plan))
    else:
        print("No archive: collection barrier not reached; remote logs retained",flush=True)
    return int(failures>0)

if __name__=="__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("ERROR",exc,file=sys.stderr)
        sys.exit(1)
