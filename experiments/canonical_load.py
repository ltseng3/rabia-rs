#!/usr/bin/env python3
"""Controlled native canonical point-load trials on the private CloudLab fixture.

Run on the documented node4 controller, only on exclusive hosts. Default is
dry-run; --execute is explicit. No install, blanket kill, remote directory
deletion, or ambiguous submission retry. Three physical replicas only.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import signal
import socket
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
HOSTS = ("apt036.apt.emulab.net", "apt033.apt.emulab.net", "apt031.apt.emulab.net")
IPS = ("10.10.1.1", "10.10.1.2", "10.10.1.3")
SSH = ("ssh", "-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
       "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3")
SCP = ("scp", "-q", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10")
FIXTURE = "runtime::v16_canonical::tests::canonical_test_replica"
MIB = 1024 * 1024


def run(cmd, *, timeout=120, output=None):
    # Own a new local process group so timeout/interrupt also stops
    # the /usr/bin/time child, not just its wrapper. Never signal a
    # preexisting process group or arbitrary remote process.
    process = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, start_new_session=True)
    try:
        raw, _ = process.communicate(timeout=timeout)
    except BaseException:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        raw, _ = process.communicate()
        if output is not None:
            output.write_text(raw)
        raise
    if output is not None:
        output.write_text(raw)
    if process.returncode:
        raise RuntimeError(f"{shlex.join(map(str, cmd))}: {process.returncode}\n"
                           + raw[-4000:])
    return raw


def remote(host, command, *, timeout=30, output=None):
    return run([*SSH, host, command], timeout=timeout, output=output)


def case(text):
    try:
        lanes, clients, group, value, workload = text.split(",")
        lanes, clients, group, value = map(int, (lanes, clients, group, value))
        if not (1 <= lanes <= 64 and 1 <= clients <= 384 and
                1 <= group <= 128 and 1 <= value <= 4096 and
                workload in ("read", "put", "mixed")):
            raise ValueError()
        return dict(lanes=lanes, clients=clients, group=group,
                    value=value, workload=workload)
    except ValueError:
        raise argparse.ArgumentTypeError("case: lanes,clients,group,value,read|put|mixed")


def parse():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--execute", action="store_true")
    p.add_argument("--case", action="append", type=case, dest="cases")
    p.add_argument("--cargo", default=str(Path.home() / ".cargo/bin/cargo"))
    p.add_argument("--out", type=Path)
    p.add_argument("--warmup", type=int, default=2)
    p.add_argument("--seconds", type=int, default=5)
    p.add_argument("--workers", type=int, default=4, help="max consensus workers per replica")
    p.add_argument("--client-workers", type=int, default=4, help="server client-I/O workers")
    p.add_argument("--load-workers", type=int, default=4)
    p.add_argument("--reply-mib", type=int, default=512)
    p.add_argument("--value-pool-mib", type=int, default=0)
    p.add_argument("--sample-every", type=int, default=0)
    p.add_argument("--encoder-slots", type=int, default=0)
    p.add_argument("--peer-port", type=int, default=19470)
    p.add_argument("--fixture-bin", type=Path, help="local testing only, with --local")
    p.add_argument("--load-bin", type=Path, help="local testing only, with --local")
    p.add_argument("--local", action="store_true", help="three local TCP processes; not physical LAN")
    a = p.parse_args()
    a.cases = a.cases or [case(x) for x in (
        "4,32,16,8,mixed", "16,128,64,8,mixed", "16,384,64,8,mixed")]
    if not (0 <= a.warmup <= 60 and 1 <= a.seconds <= 120 and
            1 <= a.workers <= 32 and 1 <= a.client_workers <= 32 and
            1 <= a.load_workers <= 32 and 1 <= a.reply_mib <= 2048 and
            0 <= a.value_pool_mib <= 2048 and 0 <= a.sample_every <= 65536 and
            0 <= a.encoder_slots <= 4096 and
            1024 <= a.peer_port < 65535):
        p.error("settings outside bounded experimental ranges")
    if bool(a.fixture_bin) != bool(a.load_bin) or ((a.fixture_bin or a.load_bin) and not a.local):
        p.error("existing binary override requires both binaries and --local")
    return a


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def artifact(cargo, args, name, out):
    raw = run([cargo, "+1.99.1", *args, "--message-format=json"],
              timeout=900, output=out)
    candidates = []
    for line in raw.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("reason") == "compiler-artifact" and event.get("executable") and (
            event.get("target", {}).get("name") == name
        ):
            candidates.append(Path(event["executable"]).resolve())
    if len(candidates) != 1 or not candidates[0].is_file():
        raise RuntimeError(f"missing unique executable for {name}: {candidates}")
    return candidates[0]


def ports():
    opened = []
    try:
        for _ in range(6):
            s = socket.socket()
            opened.append(s)
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in opened]
    finally:
        for s in opened:
            s.close()


def settings(a, c):
    return dict(
        RABIA_PIPELINE_LANES=str(c["lanes"]),
        RABIA_CONSENSUS_WORKERS=str(min(c["lanes"], a.workers)),
        RABIA_CLIENT_WORKERS=str(a.client_workers),
        RABIA_PEER_WORKERS=str(a.workers),
        RABIA_WEAK_MVC_ALL="0",
        RABIA_V16_POINT_BENCH="0",
        RABIA_STATS="1",
        RABIA_CANONICAL_TEST_REPLY_BYTES=str(a.reply_mib * MIB),
        RABIA_CANONICAL_TEST_VALUE_BYTES=str(a.value_pool_mib * MIB),
        RABIA_V16_SAMPLE_EVERY=str(a.sample_every),
        RABIA_CANONICAL_TEST_ENCODER_SLOTS=str(a.encoder_slots),
        RABIA_CLIENT_CONNECTIONS=str(max(128, (c["clients"] + 2) // 3 + 8)),
    )


def validate(raw, c, a):
    found = []
    for line in raw.splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict) and row.get("result") == "PASS":
            found.append(row)
    if len(found) != 1:
        raise RuntimeError("missing unique explicit load PASS")
    row = found[0]
    for k, expected in (("clients", c["clients"]), ("group", c["group"]),
                        ("value_bytes", c["value"]), ("seconds", a.seconds),
                        ("workload", c["workload"].capitalize())):
        if row[k] != expected:
            raise RuntimeError(f"result mismatch {k}: {row[k]} != {expected}")
    if (row["attempted_ops"] != sum(row[k] for k in
         ("completed_ops", "late_ops", "busy_ops", "too_large_ops")) or
         row["completed_ops"] <= 0 or
         row["completed_ops"] != c["group"] * sum(row["group_histogram"]) or
         len(row["group_histogram"]) != 4097):
        raise RuntimeError("invalid result counters or histogram")
    return row


def wait_ready(addrs, processes):
    for address in addrs:
        deadline = time.monotonic() + 20
        while True:
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("replica exited before ready")
            try:
                with socket.create_connection(address, timeout=0.5):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.1)


def stop_local(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)


def cleanup_remote(host, directory):
    q = shlex.quote
    # Target only the unique trial PID if it is still the deployed executable.
    script = f"""set -eu
d={q(directory)}
test -f "$d/pid" || exit 1
p=$(cat "$d/pid")
case "$p" in ''|*[!0-9]*) exit 1;; esac
same() {{ test "$(readlink /proc/$p/exe 2>/dev/null || true)" = "$d/replica"; }}
if same; then kill -TERM "$p"; fi
for i in $(seq 1 50); do
    if ! same; then exit 0; fi
    sleep .1
done
if same; then kill -KILL "$p"; fi
for i in $(seq 1 50); do
    if ! same; then exit 0; fi
    sleep .1
done
exit 1
"""
    remote(host, script)


def trial(a, c, index, out, fixture, load, deploy):
    directory = out / f"trial-{index:02d}"
    directory.mkdir()
    env = settings(a, c)
    if a.local:
        pp = ports()
        addrs = [("127.0.0.1", pp[i * 2 + 1]) for i in range(3)]
        lines = [f"127.0.0.1:{pp[i*2]} 127.0.0.1:{pp[i*2+1]}" for i in range(3)]
    else:
        addrs = [(ip, a.peer_port + 1) for ip in IPS]
        lines = [f"{ip}:{a.peer_port} {ip}:{a.peer_port+1}" for ip in IPS]
    config = directory / "cluster.conf"
    config.write_text(f"{secrets.randbits(63)}\n42\n" + "\n".join(lines) + "\n")
    (directory / "manifest.json").write_text(json.dumps(dict(case=c, settings=env,
        warmup=a.warmup, seconds=a.seconds, local=a.local), indent=2))
    processes, logs, started = [], [], []
    cleanup_errors = []
    row = None
    try:
        for i in range(3):
            log = (directory / f"replica-{i}.log").open("w")
            logs.append(log)
            if a.local:
                e = {k: v for k, v in os.environ.items() if not k.startswith("RABIA_")}
                e.update(env, RABIA_CANONICAL_TEST_CONFIG=str(config),
                         RABIA_CANONICAL_TEST_ID=str(i))
                cmd = [str(fixture), "--ignored", "--exact", FIXTURE, "--nocapture"]
                p = subprocess.Popen(cmd, cwd=ROOT, env=e, stdin=subprocess.DEVNULL,
                                     stdout=log, stderr=subprocess.STDOUT)
            else:
                host = HOSTS[i]
                path = f"{deploy}/trial-{index:02d}"
                remote(host, f"set -e; test -z \"$(ss -H -ltn '( sport = :{a.peer_port} or sport = :{a.peer_port+1} )')\"; "
                       f"mkdir {shlex.quote(path)}; ln {shlex.quote(deploy+'/replica')} {shlex.quote(path+'/replica')}")
                run([*SCP, str(config), f"{host}:{path}/cluster.conf"])
                e = dict(env, RABIA_CANONICAL_TEST_CONFIG=path + "/cluster.conf",
                         RABIA_CANONICAL_TEST_ID=str(i))
                # timeout watchdog owns the foreground shell; the exec'ed
                # test binary PID is written before execution.
                assignments = " ".join(shlex.quote(k + "=" + v) for k, v in e.items())
                inner = (f"echo $$ > {shlex.quote(path+'/pid')}; "
                         f"exec env -i PATH=/usr/bin:/bin {assignments} "
                         f"{shlex.quote(path+'/replica')} --ignored --exact {FIXTURE} --nocapture")
                command = f"timeout --kill-after=5s {a.warmup+a.seconds+180}s bash -c {shlex.quote(inner)}"
                p = subprocess.Popen([*SSH, host, command], stdin=subprocess.DEVNULL,
                                     stdout=log, stderr=subprocess.STDOUT)
                started.append((host, path))
            processes.append(p)
        wait_ready(addrs, processes)
        cmd = [str(load), ",".join(f"{ip}:{port}" for ip, port in addrs),
               str(c["clients"]), str(c["group"]), str(c["value"]), c["workload"],
               str(a.warmup), str(a.seconds), str(a.load_workers)]
        # Capture local generator CPU/RSS; /usr/bin/time includes setup/drain.
        raw = run(["/usr/bin/time", "-v", "-o", str(directory / "client-time.txt"), *cmd],
                  timeout=a.warmup+a.seconds+120, output=directory / "client.txt")
        row = validate(raw, c, a)
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("replica exited during trial")
        for i in range(3):
            if a.local:
                pid = processes[i].pid
                status = Path(f"/proc/{pid}/status").read_text()
                stat = Path(f"/proc/{pid}/stat").read_text()
                (directory / f"replica-{i}-proc.txt").write_text(status + "\n" + stat)
            else:
                host, path = started[i]
                remote(host, f"set -e; p=$(cat {shlex.quote(path+'/pid')}); "
                       f"test \"$(readlink /proc/$p/exe)\" = {shlex.quote(path+'/replica')}; "
                       "cat /proc/$p/status /proc/$p/stat",
                       output=directory / f"replica-{i}-proc.txt")
    finally:
        if a.local:
            for p in processes:
                stop_local(p)
        else:
            for host, path in started:
                try:
                    cleanup_remote(host, path)
                except Exception as e:
                    cleanup_errors.append(str(e))
            for p in processes:
                try:
                    p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    cleanup_errors.append("SSH session still running after targeted cleanup")
                    stop_local(p)
        for log in logs:
            log.close()
        (directory / "cleanup.json").write_text(json.dumps(cleanup_errors))
        if cleanup_errors:
            raise RuntimeError("cleanup uncertain; stop sweep: " + repr(cleanup_errors))
    if row is None:
        raise RuntimeError("no accepted result")
    (directory / "result.json").write_text(json.dumps(row, indent=2))
    return {k: v for k, v in row.items() if k != "group_histogram"}


def main():
    a = parse()
    print(json.dumps(dict(cases=a.cases, local=a.local, hosts=HOSTS if not a.local else [],
                          sample_every=a.sample_every, value_pool_mib=a.value_pool_mib,
                          encoder_slots=a.encoder_slots,
                          reply_mib=a.reply_mib, execute=a.execute), indent=2), flush=True)
    if not a.execute:
        return
    if not (a.local and a.fixture_bin) and run(["git", "status", "--porcelain", "--untracked-files=no"]).strip():
        raise RuntimeError("tracked worktree must be clean")
    if not a.local and not socket.gethostname().startswith("node4"):
        raise RuntimeError("physical mode requires documented node4 controller")
    tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + secrets.token_hex(4)
    out = (a.out or (Path.home() / f"rabia-canonical-load-{tag}")).resolve()
    out.mkdir(parents=True, exist_ok=False)
    deploy = f"/tmp/rabia-canonical-load-{tag}"
    (out / "revision.txt").write_text(run(["git", "rev-parse", "HEAD"]))
    run(["lscpu"], output=out / "controller-cpu.txt")
    run(["free", "-h"], output=out / "controller-memory.txt")
    if a.fixture_bin:
        fixture, load = a.fixture_bin.resolve(), a.load_bin.resolve()
    else:
        fixture = artifact(a.cargo, ["test", "--locked", "--release", "--lib", "--no-run"],
                           "rabia_rs", out / "fixture-build.log")
        load = artifact(a.cargo, ["build", "--locked", "--release", "--bin", "rabia-canonical-load"],
                        "rabia-canonical-load", out / "load-build.log")
    hashes = dict(fixture=digest(fixture), load=digest(load))
    (out / "binary-sha256.json").write_text(json.dumps(hashes))
    if not a.local:
        boot_ids = set()
        for i, (host, ip) in enumerate(zip(HOSTS, IPS)):
            route = run(["ip", "route", "get", ip], output=out / f"route-{i}.txt")
            if "src 10.10.1.5" not in route:
                raise RuntimeError("unexpected controller data route")
            inventory = remote(host, "set -e; hostname; cat /proc/sys/kernel/random/boot_id; "
                               f"ip -o -4 addr show | grep -F ' {ip}/'; "
                               "lscpu; free -h; df -h /tmp",
                               output=out / f"inventory-{i}.txt")
            boot = inventory.splitlines()[1]
            if boot in boot_ids:
                raise RuntimeError("replicas do not have distinct boot IDs")
            boot_ids.add(boot)
            remote(host, f"mkdir {shlex.quote(deploy)}")
            run([*SCP, str(fixture), f"{host}:{deploy}/replica"], timeout=180)
            remote(host, f"set -e; chmod +x {shlex.quote(deploy+'/replica')}; "
                   f"echo '{hashes['fixture']}  {deploy}/replica' | sha256sum -c -; "
                   f"ldd {shlex.quote(deploy+'/replica')}", output=out / f"binary-{i}.txt")
    rows = []
    for i, c in enumerate(a.cases):
        print(f"trial {i}: {c}", flush=True)
        row = trial(a, c, i, out, fixture, load, deploy)
        rows.append(dict(case=c, result=row))
        (out / "summary.json").write_text(json.dumps(rows, indent=2))
        print(json.dumps(row), flush=True)
    print(f"PASS all trials; evidence directory: {out}", flush=True)


if __name__ == "__main__":
    main()
