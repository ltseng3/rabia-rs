#!/usr/bin/env bash
# Run from dev/v5-partitioned-pipeline. Linux, Python >=3.11.
# BATCHES=0: reconnect per operation; 1: persistent; >1: transport group.
set -euo pipefail
export REPLICAS="${REPLICAS:-3}"
export BATCHES="${BATCHES:-32}"
export CONSENSUS_BATCHES="${CONSENSUS_BATCHES:-1 4 8 16 32}"
export RABIA_STATS=1
export RABIA_PEER_BATCH="${RABIA_PEER_BATCH:-16}"
export TRIALS="${TRIALS:-5}"
export CLIENTS="${CLIENTS:-32}"
export WARMUP="${WARMUP:-2}"
export SECONDS_RUN="${SECONDS_RUN:-5}"
export KEYS="${KEYS:-64}"
export WRITE_PCT="${WRITE_PCT:-50}"
export REQUEST_TIMEOUT="${REQUEST_TIMEOUT:-10}"
export CORES_PER_REPLICA="${CORES_PER_REPLICA:-4}"
export RABIA_CLIENT_WORKERS="${RABIA_CLIENT_WORKERS:-1}"
export RABIA_PEER_WORKERS="${RABIA_PEER_WORKERS:-1}"
export RABIA_APP_WINDOW="${RABIA_APP_WINDOW:-64}"
export RABIA_PIPELINE_LANES="${RABIA_PIPELINE_LANES:-1}"
export RABIA_CONSENSUS_WORKERS="${RABIA_CONSENSUS_WORKERS:-1}"
export RABIA_PIPELINE_ROUNDS="${RABIA_PIPELINE_ROUNDS:-2}"
export SERVER_CPUS="${SERVER_CPUS:-}" # comma-separated physical CPU representatives
export CLIENT_CPU="${CLIENT_CPU:-}"
export OUT="${OUT:-bench-parallel-$(date +%Y%m%d-%H%M%S)}"
export SERVER="${SERVER:-target/release/rabia-server}"
[[ -f Cargo.toml ]] || { echo 'Run from Rabia-RS V3 repository root' >&2; exit 1; }
command -v python3 >/dev/null
command -v taskset >/dev/null
command -v lscpu >/dev/null
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
    cargo build --locked --release --bin rabia-server
fi
[[ -x "$SERVER" ]] || { echo "Missing executable: $SERVER" >&2; exit 1; }
mkdir -p "$OUT"
{
    git rev-parse HEAD
    git status --short
    uname -a
    lscpu
    env | grep -E '^(REPLICAS|BATCHES|CONSENSUS_BATCHES|RABIA_STATS|RABIA_PEER_BATCH|TRIALS|CLIENTS|WARMUP|SECONDS_RUN|KEYS|WRITE_PCT|REQUEST_TIMEOUT|SERVER_CPUS|CLIENT_CPU|CORES_PER_REPLICA|RABIA_CLIENT_WORKERS|RABIA_PEER_WORKERS|RABIA_APP_WINDOW|RABIA_PIPELINE_LANES|RABIA_CONSENSUS_WORKERS|RABIA_PIPELINE_ROUNDS)=' | sort
} > "$OUT/environment.txt"
python3 -u - <<'PY'
import asyncio
import csv
import math
import os
from pathlib import Path
import random
import re
import secrets
import signal
import socket
import statistics
import struct
import subprocess
import time

counts = [int(n) for n in os.environ['REPLICAS'].split()]
batches = [int(b) for b in os.environ['BATCHES'].split()]
peer_batch = int(os.environ['RABIA_PEER_BATCH'])
consensus_batches = [int(b) for b in os.environ['CONSENSUS_BATCHES'].split()]
if not consensus_batches or len(set(consensus_batches)) != len(consensus_batches) or any(not 1 <= b <= 64 for b in consensus_batches):
    raise SystemExit('CONSENSUS_BATCHES must be distinct integers 1..64')
if not batches or len(set(batches)) != len(batches) or any(b<0 or b>64 for b in batches) or not 1<=peer_batch<=64:
    raise SystemExit('BATCHES must be distinct integers 0..64; RABIA_PEER_BATCH 1..64')
trials = int(os.environ['TRIALS'])
clients = int(os.environ['CLIENTS'])
warmup = float(os.environ['WARMUP'])
duration = float(os.environ['SECONDS_RUN'])
keys = int(os.environ['KEYS'])
write_pct = int(os.environ['WRITE_PCT'])
timeout = float(os.environ['REQUEST_TIMEOUT'])
out = Path(os.environ['OUT'])
server = Path(os.environ['SERVER']).resolve()
if not counts or any(n < 1 or n % 2 == 0 or n > 65535 for n in counts):
    raise SystemExit('REPLICAS must contain positive odd membership sizes')
if not (trials > 0 and 0 < clients <= 4096 and warmup >= 0 and duration > 0
        and 0 < keys <= 2**32 and 0 <= write_pct <= 100 and timeout > 0):
    raise SystemExit('Invalid workload parameters')
allowed = os.sched_getaffinity(0)
physical = {}
for line in subprocess.check_output(['lscpu', '-p=CPU,CORE,SOCKET'], text=True).splitlines():
    if line.startswith('#') or not line.strip():
        continue
    cpu, core, package = map(int, line.split(','))
    if cpu in allowed:
        physical.setdefault((package, core), cpu)
cores = list(physical.values())
width = int(os.environ['CORES_PER_REPLICA'])
if width < 1:
    raise SystemExit('CORES_PER_REPLICA must be positive')
needed = width * max(counts)
explicit = os.environ['SERVER_CPUS']
server_cpus = [int(x) for x in explicit.split(',')] if explicit else cores[:needed]
if len(server_cpus) != needed or len(set(server_cpus)) != needed or not set(server_cpus) <= set(cores):
    raise SystemExit(f'Need {needed} distinct physical core representatives plus a separate client core; reduce REPLICAS or CORES_PER_REPLICA. See lscpu -p=CPU,CORE,SOCKET.')
client_setting = os.environ['CLIENT_CPU']
remaining = [c for c in cores if c not in server_cpus]
if not remaining:
    raise SystemExit('No spare physical core for client')
client_cpu = int(client_setting) if client_setting else remaining[0]
if client_cpu not in remaining:
    raise SystemExit('CLIENT_CPU must be a separate allowed physical core representative')
assignments = [server_cpus[i:i+width] for i in range(0, needed, width)]
with (out / 'environment.txt').open('a') as f:
    print(f'actual_server_cpu_sets={assignments}\nactual_client_cpu={client_cpu}', file=f)
print(f'Server CPU sets: {assignments}; client CPU: {client_cpu}')
os.sched_setaffinity(0, {client_cpu})

# All requests are real KV operations. Transport groups are split into immutable consensus batches by the proxy.
fmt = struct.Struct('>BQQQHBIQ')
assert fmt.size == 40

def frame(payload):
    return struct.pack('>H',len(payload)) + payload

async def close(writer):
    if writer is not None:
        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(), 1)
        except (OSError, TimeoutError):
            pass

async def phase(ports, seconds, sequences, generators, batch, sessions):
    start = time.perf_counter_ns()
    end = start + int(seconds * 1e9)
    stop = asyncio.Event()
    async def worker(i):
        lat, errors = [], []
        late = reads = writes = 0
        rng = generators[i]
        while not stop.is_set() and time.perf_counter_ns() < end:
            ops = []
            frames = []
            for _ in range(max(1,batch)):
                sequences[i] += 1
                key = rng.randrange(keys)
                op = int(rng.randrange(100) < write_pct)
                value = rng.getrandbits(64) if op else 0
                frames.append(frame(fmt.pack(0,i+1,sequences[i],0,0,op,key,value)))
                ops.append(op)
            payload = b''.join(frames)
            if batch > 1:
                payload = frame(struct.pack('>BH',6,batch)) + payload
            sent = time.perf_counter_ns()
            try:
                async with asyncio.timeout(timeout):
                    if sessions[i] is None:
                        sessions[i] = await asyncio.open_connection('127.0.0.1',ports[i%len(ports)])
                    reader, writer = sessions[i]
                    writer.write(payload)
                    await writer.drain()
                    for op in ops:
                        size = struct.unpack('>H',await reader.readexactly(2))[0]
                        if size not in (1,9):
                            raise ValueError(f'bad response length: {size}')
                        response = await reader.readexactly(size)
                        if response != b'\x00' and not (size==9 and response[0]==1):
                            raise ValueError(f'conflict or invalid response: {response.hex()}')
                        finish = time.perf_counter_ns()
                        if finish <= end:
                            lat.append((finish-sent)/1e6)
                            reads += op==0
                            writes += op==1
                        else:
                            late += 1
            except (OSError, TimeoutError, asyncio.IncompleteReadError, ValueError) as e:
                errors.append(f'client {i+1} group ending at seq {sequences[i]}: {type(e).__name__}: {e}')
                stop.set()
                break
            finally:
                if batch == 0 and sessions[i] is not None:
                    await close(sessions[i][1])
                    sessions[i] = None
        return lat,late,errors,reads,writes
    results = await asyncio.gather(*(worker(i) for i in range(clients)))
    elapsed = (time.perf_counter_ns()-start)/1e9
    return ([x for r in results for x in r[0]],sum(r[1] for r in results),
            [x for r in results for x in r[2]],sum(r[3] for r in results),
            sum(r[4] for r in results),elapsed)

async def workload(ports,trial,batch):
    sequences = [0]*clients
    generators = [random.Random(trial*1_000_003+i) for i in range(clients)]
    sessions = [None]*clients
    try:
        if warmup:
            w = await phase(ports,warmup,sequences,generators,batch,sessions)
            if w[2]:
                raise RuntimeError('warmup: '+'; '.join(w[2]))
        return await phase(ports,duration,sequences,generators,batch,sessions)
    finally:
        await asyncio.gather(*(close(s[1]) for s in sessions if s is not None))

def free_ports(n):
    sockets = [socket.socket() for _ in range(2*n)]
    try:
        for s in sockets:
            s.bind(('127.0.0.1', 0))
        p = [s.getsockname()[1] for s in sockets]
        return p[::2], p[1::2]
    finally:
        for s in sockets:
            s.close()

def ready(processes, ports):
    deadline = time.monotonic() + 15
    for port in ports:
        while True:
            if any(p.poll() is not None for p in processes):
                raise RuntimeError('replica exited during startup')
            try:
                with socket.create_connection(('127.0.0.1', port), timeout=.2):
                    break
            except OSError:
                if time.monotonic() > deadline:
                    raise RuntimeError('replica startup timed out')
                time.sleep(.05)

def pct(values, p):
    return values[max(0, math.ceil(p * len(values)) - 1)] if values else float('nan')

def run(n, trial, batch, consensus_batch):
    directory = out / f'n{n}-b{batch}-cb{consensus_batch}-trial{trial}'
    directory.mkdir(exist_ok=False)
    peer, client = free_ports(n)
    config = directory / 'cluster.conf'
    config.write_text(f'{secrets.randbits(64)}\n{trial}\n' + ''.join(
        f'127.0.0.1:{peer[i]} 127.0.0.1:{client[i]}\n' for i in range(n)))
    processes, logs = [], []
    row = dict(replicas=n, batch=batch, consensus_batch=consensus_batch, peer_batch=peer_batch, trial=trial, clients=clients, max_inflight=clients*max(1,batch), seconds=duration,
               completed=0, ops_sec='', reads=0, writes=0, p50_ms='', p95_ms='',
               p99_ms='', late=0, errors=0, status='FAILED', elapsed_incl_drain_s='', queue_drops=0, sampled_slots='', sampled_nonempty='', sampled_empty_pct='', sampled_batch_mean='', sampled_local_decisions='', sampled_local_fast_pct='', sampled_local_phases='', sampled_coins='', sampled_applied='', sampled_executed='', sampled_apply_lag='', sampled_merged='', sampled_buffered='', sampled_peak_buffered='', sampled_out_of_order='', sampled_idle='', pipeline_lanes=int(os.environ['RABIA_PIPELINE_LANES']), consensus_workers=int(os.environ['RABIA_CONSENSUS_WORKERS']), pipeline_rounds=int(os.environ['RABIA_PIPELINE_ROUNDS']), cores_per_replica=width, client_workers=os.environ['RABIA_CLIENT_WORKERS'], peer_workers=os.environ['RABIA_PEER_WORKERS'])
    try:
        env = dict(os.environ, RABIA_CONSENSUS_BATCH=str(consensus_batch), RABIA_STATS='1')
        for i in range(n):
            log = (directory / f'replica{i}.log').open('w')
            logs.append(log)
            cpu = ",".join(map(str, assignments[i]))
            processes.append(subprocess.Popen(['taskset', '-c', str(cpu), str(server), str(config), str(i)],
                                             stdout=log, stderr=subprocess.STDOUT, env=env))
        ready(processes, client)
        # Allow initial connections/ticks to settle; warm-up and measurement
        # share the same state and monotonically increasing request IDs.
        time.sleep(.5)
        lat, late, errors, reads, writes, elapsed = asyncio.run(workload(client, trial, batch))
        lat.sort()
        row.update(completed=len(lat), reads=reads, writes=writes, late=late, errors=len(errors),
                   elapsed_incl_drain_s=f'{elapsed:.3f}')
        if errors or any(p.poll() is not None for p in processes) or not lat:
            raise RuntimeError('; '.join(errors) or 'replica exited or no completions')
        row.update(ops_sec=f'{len(lat)/duration:.2f}', p50_ms=f'{pct(lat,.50):.3f}',
                   p95_ms=f'{pct(lat,.95):.3f}', p99_ms=f'{pct(lat,.99):.3f}', status='OK')
    except Exception as e:
        row['errors'] = max(1, row['errors'])
        (directory / 'failure.txt').write_text(str(e) + '\n')
        print(f'  FAILED: {e}', flush=True)
    finally:
        for p in processes:
            if p.poll() is None:
                p.terminate()
        for p in processes:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill(); p.wait()
        for log in logs:
            log.close()
        for log in directory.glob('replica*.log'):
            matches = re.findall(r'outbound queue drops \(cumulative\): (\d+)', log.read_text(errors='replace'))
            row['queue_drops'] += int(matches[-1]) if matches else 0
        samples = []
        for log in sorted(directory.glob('replica*.log')):
            for line in log.read_text(errors='replace').splitlines():
                if not line.startswith('rabia_stats '):
                    continue
                sample = {k: int(v) for k,v in re.findall(r'(\w+)=(\d+)',line)}
                if 'installed' in sample:
                    samples.append(sample)
        if samples:
            fields = sorted({k for sample in samples for k in sample})
            with (directory/'protocol-samples.csv').open('w',newline='') as f:
                writer = csv.DictWriter(f,fieldnames=fields)
                writer.writeheader(); writer.writerows(samples)
            r0 = [sample for sample in samples if sample.get('replica')==0]
            if r0:
                # Cumulative R0 sample: includes warmup and stops at last tick.
                # Do not add installed slots across replicas or confuse local
                # decisions with learned slots. This is NOT exact timed-window data.
                z=r0[-1]
                ratio=lambda a,b: a/b if b else float('nan')
                row.update(sampled_slots=z['installed'], sampled_nonempty=z['nonempty'],
                    sampled_empty_pct=f"{100*ratio(z['empty'],z['installed']):.2f}",
                    sampled_batch_mean=f"{ratio(z['batch_entries'],z['nonempty']):.2f}",
                    sampled_local_decisions=z['local_decisions'],
                    sampled_local_fast_pct=f"{100*ratio(z['local_fast'],z['local_decisions']):.2f}",
                    sampled_local_phases=f"{ratio(z['local_phases'],z['local_decisions']):.2f}",
                    sampled_coins=z['coin_requests'], sampled_applied=z.get('applied',''), sampled_executed=z.get('executed',''), sampled_apply_lag=z.get('merged',z['installed'])-z['applied'] if 'applied' in z else '',
                    sampled_merged=z.get('merged',''), sampled_buffered=z.get('buffered',''),
                    sampled_peak_buffered=z.get('peak_buffered',''), sampled_out_of_order=z.get('out_of_order',''),
                    sampled_idle=z.get('idle',''))
    print(f"n={n:2d} b={batch:2d} cb={consensus_batch:2d} trial={trial} status={row['status']} ops/s={row['ops_sec']} "
          f"p50={row['p50_ms']}ms p99={row['p99_ms']}ms late={row['late']} "
          f"errors={row['errors']} reported_drops={row['queue_drops']} "
          f"R0_sample_slots={row['sampled_slots']} mean_batch={row['sampled_batch_mean']} empty%={row['sampled_empty_pct']} local_fast%={row['sampled_local_fast_pct']} apply_lag={row['sampled_apply_lag']} buffered={row['sampled_buffered']} peak_buffered={row['sampled_peak_buffered']} out_of_order={row['sampled_out_of_order']} idle={row['sampled_idle']}", flush=True)
    return row

def terminate(_signum, _frame):
    raise KeyboardInterrupt
signal.signal(signal.SIGTERM, terminate)
rows = []
with (out / 'results.csv').open('w', newline='') as f:
    writer = None
    for n in counts:
        for batch in batches:
            for cb in consensus_batches:
                for trial in range(1,trials+1):
                    row = run(n,trial,batch,cb)
                    if writer is None:
                        writer = csv.DictWriter(f,fieldnames=list(row))
                        writer.writeheader()
                    writer.writerow(row); f.flush()
                    rows.append(row)
print('\nTransport batch (b) is requests per client group; cb is maximum requests per consensus slot.')
print('Protocol columns are median of cumulative R0 snapshots, including warmup, not exact measurement-window deltas.')
print('Median of successful trials (failed trials excluded and reported):')
print(f"{'replicas':>8} {'b':>4} {'cb':>4} {'inflight':>9} {'ok/total':>10} {'ops/s':>12} {'p50 ms':>10} {'p99 ms':>10} {'mean batch':>11} {'empty %':>9} {'local fast %':>13}")
for n in counts:
    for batch in batches:
        for cb in consensus_batches:
            group = [r for r in rows if r['replicas']==n and r['batch']==batch and r['consensus_batch']==cb and r['status']=='OK']
            prefix = f'{n:8d} {batch:4d} {cb:4d} {clients*max(1,batch):9d} {len(group):4d}/{trials:<5d}'
            if group:
                def median(k):
                    values=[float(r[k]) for r in group if r[k]!='' and math.isfinite(float(r[k]))]
                    return statistics.median(values) if values else float('nan')
                print(f'{prefix} {median("ops_sec"):12.2f} {median("p50_ms"):10.3f} {median("p99_ms"):10.3f} {median("sampled_batch_mean"):11.2f} {median("sampled_empty_pct"):9.2f} {median("sampled_local_fast_pct"):13.2f}')
            else:
                print(f'{prefix} {"FAILED":>12}')
print(f'Raw results, configuration, environment and server logs: {out}')
raise SystemExit(0 if all(r['status']=='OK' for r in rows) else 1)
PY
