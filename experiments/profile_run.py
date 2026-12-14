#!/usr/bin/env python3
"""Run one Linux replica and sample its threads in the scheduled window."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

INTERVAL_NS = 100_000_000


def parse_stat(line):
    end = line.rindex(")")
    tid, name = line[:end].split(" (", 1)
    fields = line[end + 2:].split()  # Starts at Linux proc stat field 3.
    return dict(tid=int(tid), name=name, start_ticks=int(fields[19]),
                cpu_ticks=int(fields[11]) + int(fields[12]))


def thread_sample(pid, schedstats):
    rows = []
    for task in sorted(Path(f"/proc/{pid}/task").iterdir()):
        try:
            row = parse_stat((task / "stat").read_text())
        except (FileNotFoundError, ProcessLookupError):
            continue
        if schedstats != 0:
            try:
                row["run_delay_ns"] = int((task / "schedstat").read_text().split()[1])
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                pass
        rows.append(row)
    return rows


def record(folder, child):
    gate = folder / "profile-window.json"
    while not gate.exists():
        if child.poll() is not None:
            return
        time.sleep(.02)
    window = json.loads(gate.read_text())
    begin = time.monotonic_ns() + (window["begin_ns"] - time.time_ns())
    end = begin + window["duration_ns"]
    if time.monotonic_ns() >= begin:
        raise RuntimeError("profiling schedule arrived after window start")
    try:
        schedstats = int(Path("/proc/sys/kernel/sched_schedstats").read_text())
    except (FileNotFoundError, PermissionError):
        schedstats = None

    with (folder / "profile-threads.jsonl").open("w", buffering=1) as out:
        def emit(**row):
            print(json.dumps(row), file=out)

        emit(pid=child.pid, ticks_per_second=os.sysconf("SC_CLK_TCK"),
             schedstats=schedstats, sampler_cpus=sorted(os.sched_getaffinity(0)),
             begin_ns=window["begin_ns"], duration_ns=window["duration_ns"])
        target = begin
        cpu_start = None
        while True:
            time.sleep(max(0, target - time.monotonic_ns()) / 1e9)
            if child.poll() is not None:
                raise RuntimeError("replica exited during profiling")
            now = time.monotonic_ns()
            if cpu_start is None:
                cpu_start = time.process_time_ns()
            emit(offset_ns=now - begin, threads=thread_sample(child.pid, schedstats))
            if target == end:
                emit(sampler_cpu_ns=time.process_time_ns() - cpu_start)
                break
            # Skip missed interior ticks if the sampler itself was delayed.
            target = min(end, begin + ((max(target, now) - begin) // INTERVAL_NS + 1) * INTERVAL_NS)
    (folder / "profile-complete").touch()


def main():
    folder = Path(sys.argv[1])
    def interrupted(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    child = subprocess.Popen(sys.argv[2:])
    try:
        record(folder, child)
        return child.wait()
    except KeyboardInterrupt:
        return 0
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"ERROR replica profiler: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
