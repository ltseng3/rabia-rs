"""Regression tests for the fixed-rate client's outcome accounting."""
import asyncio
import pathlib
import random
import struct
import sys
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "experiments"))
from client import close, frame, open_phase
from metrics import host_offer_rate, summarize


class TestOpenLoop(unittest.IsolatedAsyncioTestCase):
    async def test_fixed_schedule_counts_rejection_unknown_and_unsent(self):
        attempts = 0

        async def respond(reader, writer):
            nonlocal attempts
            try:
                while True:
                    size = struct.unpack(">H", await reader.readexactly(2))[0]
                    await reader.readexactly(size)
                    attempts += 1
                    await asyncio.sleep(.006)
                    if attempts == 2:
                        return  # Vanish after reading a complete request.
                    writer.write(frame(b"\x03" if attempts == 1 else b"\x00"))
                    await writer.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        s = await asyncio.start_server(respond, "127.0.0.1", 0)
        sessions = [None]
        try:
            address = s.sockets[0].getsockname()[:2]
            cfg = dict(clients=1, offset=0, targets=[0], addresses=[address], host_offer_rate=2000,
                       write_pct=50, keys=16, request_timeout=.5)
            begin = time.monotonic_ns() + 2_000_000
            row = await open_phase(cfg, sessions, [0], [random.Random(1)],
                                   begin, begin + 300_000_000, True)
            self.assertEqual(row["scheduled"], 600)
            self.assertEqual(row["sent"] + row["unsent"], 600)
            self.assertEqual(row["sent"], row["reads"] + row["writes"] + row["late"]
                             + row["rejected"] + row["unknown"])
            self.assertEqual(row["rejected"], 1)
            self.assertEqual(row["unknown"], 1)
            self.assertGreater(row["unsent"], 0)
            self.assertGreater(row["reads"] + row["writes"] + row["late"], 0)
            self.assertEqual(sum(row["histogram"].values()), row["reads"] + row["writes"])
        finally:
            await close(sessions[0])
            s.close()
            await s.wait_closed()

    async def test_zero_success_has_no_latency_percentiles_and_bad_totals_fail(self):
        case = dict(offered_ops_s=11, total_clients=3, duration_seconds=1)
        self.assertEqual([host_offer_rate(case, 0, 2), host_offer_rate(case, 2, 1)], [7, 4])
        record = dict(node=0, clients=2, trial_id="trial", measurement_seconds=1, errors=0,
                      bin_ns=10000, completed=0, reads=0, writes=0, late=0, rejected=3, unknown=0,
                      scheduled=7, sent=3, unsent=4, max_dispatch_lag_ns=20, histogram={},
                      start_late_ns=0, scheduled_measurement_ns=123, drain_ns=0, process_cpu_seconds=0)
        other = dict(record, node=1, clients=1, scheduled=4, unsent=1)
        summary = summarize(case, [record, other], {0: 2, 1: 1}, "trial")
        self.assertIsNone(summary["p99_ms"])
        self.assertEqual(summary["rejected_ops_s"], 6)
        with self.assertRaisesRegex(ValueError, "operation accounting"):
            summarize(case, [record, dict(other, unknown=2)], {0: 2, 1: 1}, "trial")
