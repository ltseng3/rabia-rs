"""Bound clock offset over an already-established SSH byte stream."""
from __future__ import annotations
import os
import selectors
import subprocess
import tempfile
import time

# A new timestamp is generated only after receiving each request. SSH
# connection setup, interpreter startup and teardown are outside samples.
PROBE = """import sys,time
print('READY',flush=True)
for line in sys.stdin:
    if line != 'time\\n':
        raise ValueError('unexpected clock probe')
    print(time.time_ns(),flush=True)
"""

class ClockCheckError(RuntimeError):
    """A sweep-wide timing prerequisite failed."""

def probe_bounds(argv, samples=5, startup_timeout=20, sample_timeout=3):
    """Return the narrowest conservative offset interval in nanoseconds.

    Assumes wall clocks do not step during the exchange. Does not assume
    symmetric network delays or use an inferred midpoint as a bound.
    """
    if samples < 1:
        raise ValueError("at least one clock sample required")
    with tempfile.TemporaryFile() as stderr:
        with subprocess.Popen(argv,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                              stderr=stderr,bufsize=0) as proc:
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(proc.stdout,selectors.EVENT_READ)
                    pending=bytearray()
                    def receive_line(timeout):
                        deadline=time.monotonic()+timeout
                        while b"\n" not in pending:
                            remaining=deadline-time.monotonic()
                            if remaining<=0 or not selector.select(remaining):
                                raise ClockCheckError("clock probe response timed out")
                            chunk=os.read(proc.stdout.fileno(),4096)
                            if not chunk:
                                raise ClockCheckError("clock probe exited before response")
                            pending.extend(chunk)
                            if len(pending)>4096:
                                raise ClockCheckError("oversized clock probe response")
                        line,_,rest=pending.partition(b"\n")
                        pending[:]=rest
                        return bytes(line)
                    if receive_line(startup_timeout)!=b"READY":
                        raise ClockCheckError("unexpected clock probe startup response")
                    best=None
                    for _ in range(samples):
                        t0=time.time_ns()
                        mono0=time.monotonic_ns()
                        proc.stdin.write(b"time\n")
                        line=receive_line(sample_timeout)
                        t1=time.time_ns()
                        mono1=time.monotonic_ns()
                        if abs((t1-t0)-(mono1-mono0))>1_000_000:
                            raise ClockCheckError("controller wall clock stepped during probe")
                        try:
                            remote_ns=int(line)
                        except ValueError as exc:
                            raise ClockCheckError("invalid clock probe timestamp") from exc
                        interval=(remote_ns-t1,remote_ns-t0)
                        if best is None or interval[1]-interval[0]<best[1]-best[0]:
                            best=interval
                    return best
            except (ClockCheckError,OSError) as exc:
                stderr.seek(0)
                detail=stderr.read(4096).decode(errors="replace").strip()
                raise ClockCheckError(f"{exc}"+(f"; ssh: {detail}" if detail else "")) from exc
            finally:
                proc.stdin.close()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

def require_tolerance(bounds,tolerance_ms):
    if max(abs(bounds[0]),abs(bounds[1]))>tolerance_ms*1_000_000:
        raise ClockCheckError(f"clock offset bounds {bounds} ns exceed {tolerance_ms} ms; check time synchronization and SSH latency")
