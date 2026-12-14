"""Regression tests for the fixed-rate client's outcome accounting."""
import asyncio
import pathlib
import random
import struct
import sys
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "experiments"))
from client import FMT, close, frame, groups_before, make_group, open_phase
from driver_pool import merge_rows, split_config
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
            self.assertEqual(row["sent_groups"], row["sent"])
            self.assertEqual(row["unsent"], row["pool_missed"] + row["pacing_missed"]
                             + row["pre_send_failed"])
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

    async def test_group_overload_and_partial_reply_use_operation_counts(self):
        groups = []

        async def respond(reader, writer):
            try:
                while True:
                    n = struct.unpack(">H", await reader.readexactly(2))[0]
                    tag, size = struct.unpack(">BH", await reader.readexactly(n))
                    self.assertEqual(tag, 6)
                    for _ in range(size):
                        n = struct.unpack(">H", await reader.readexactly(2))[0]
                        self.assertEqual(n, FMT.size)
                        await reader.readexactly(n)
                    groups.append(size)
                    if len(groups) == 1:
                        writer.write(frame(b"\x03"))
                    elif len(groups) == 2:
                        writer.write(frame(b"\x00") * 2)
                        await writer.drain()
                        return
                    else:
                        writer.write(frame(b"\x00") * size)
                    await writer.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(respond, "127.0.0.1", 0)
        sessions = [None]
        try:
            address = server.sockets[0].getsockname()[:2]
            cfg = dict(clients=1, offset=0, targets=[0], addresses=[address], host_offer_rate=160,
                       transport_batch=8, send_lag_us=20000, write_pct=50, keys=16, request_timeout=.5)
            begin = time.monotonic_ns() + 2_000_000
            row = await open_phase(cfg, sessions, [0], [random.Random(7)],
                                   begin, begin + 450_000_000, True)
            self.assertEqual(row["scheduled"], 72)
            self.assertEqual(row["rejected"], 8)
            self.assertEqual(row["unknown"], 6)
            self.assertEqual(row["sent_groups"], len(groups))
            self.assertEqual(row["sent"], sum(groups))
            self.assertEqual(row["sent"], row["reads"] + row["writes"] + row["late"]
                             + row["rejected"] + row["unknown"])
            self.assertEqual(row["unsent"], row["pool_missed"] + row["pacing_missed"]
                             + row["pre_send_failed"])
        finally:
            await close(sessions[0])
            server.close()
            await server.wait_closed()

    async def test_zero_success_has_no_latency_percentiles_and_bad_totals_fail(self):
        case = dict(offered_ops_s=11, total_clients=3, duration_seconds=1)
        self.assertEqual([host_offer_rate(case, 0, 2), host_offer_rate(case, 2, 1)], [7, 4])
        record = dict(node=0, clients=2, trial_id="trial", measurement_seconds=1, errors=0,
                      bin_ns=10000, completed=0, reads=0, writes=0, late=0, rejected=3, unknown=0,
                      scheduled=7, sent=3, unsent=4, sent_groups=3, pool_missed=3,
                      pacing_missed=1, pre_send_failed=0, max_dispatch_lag_ns=20, histogram={},
                      start_late_ns=0, scheduled_measurement_ns=123, drain_ns=0, process_cpu_seconds=0)
        other = dict(record, node=1, clients=1, scheduled=4, unsent=1, pool_missed=0)
        summary = summarize(case, [record, other], {0: 2, 1: 1}, "trial")
        self.assertIsNone(summary["p99_ms"])
        self.assertEqual(summary["rejected_ops_s"], 6)
        with self.assertRaisesRegex(ValueError, "operation accounting"):
            summarize(case, [record, dict(other, unknown=2)], {0: 2, 1: 1}, "trial")
        grouped = [dict(row, sent_groups=1) for row in (record, other)]
        summary = summarize(dict(case, transport_batch=64), grouped, {0: 2, 1: 1}, "trial")
        self.assertEqual(summary["sent_groups_s"], 2)
        self.assertEqual(summary["sent_ops_s"], 6)
        with self.assertRaisesRegex(ValueError, "operation accounting"):
            summarize(case, grouped, {0: 2, 1: 1}, "trial")


class TestEncodingAndShards(unittest.TestCase):
    def test_group_encoding_preserves_individual_ids(self):
        cfg = dict(write_pct=100, keys=16)
        for count in (1, 5, 64):
            ops, payload = make_group(cfg, 12, 97, random.Random(9), count)
            self.assertEqual(ops, [1] * count)
            start = 0
            if count > 1:
                self.assertEqual(struct.unpack_from(">HBH", payload), (3, 6, count))
                start = 5
            for i in range(count):
                size = struct.unpack_from(">H", payload, start)[0]
                self.assertEqual(size, FMT.size)
                tag, client, seq, proxy_seq, proxy, op, key, _ = FMT.unpack_from(payload, start + 2)
                self.assertEqual((tag, client, seq, proxy_seq, proxy, op), (0, 12, 97 + i, 0, 0, 1))
                self.assertIn(key, range(16))
                start += 2 + size
            self.assertEqual(start, len(payload))

    def test_skipping_stale_schedule_preserves_boundaries(self):
        # Due times are floor(index * 10 / 3).
        self.assertEqual([groups_before(t, 3, 10) for t in (-1, 0, 1, 3, 4, 6, 7, 10)],
                         [0, 0, 1, 1, 2, 2, 3, 3])

    def test_shards_keep_the_exact_rate_targets_and_cpu(self):
        cfg = dict(clients=7, offset=4, targets=[0, 1, 2, 0, 1, 2, 0], host_offer_rate=51)
        shards = list(split_config(cfg, 3))
        self.assertEqual([(s["offset"], s["clients"]) for s in shards], [(4, 3), (7, 2), (9, 2)])
        self.assertEqual([s["host_offer_rate"] for s in shards], [21, 15, 15])
        self.assertEqual(sum((s["targets"] for s in shards), []), cfg["targets"])
        row = dict(node=0, trial_id="x", measurement_seconds=1, scheduled_measurement_ns=1,
                   bin_ns=10_000, clients=3, histogram={"1": 3}, process_cpu_seconds=.6,
                   max_dispatch_lag_ns=30)
        other = dict(row, clients=4, histogram={"1": 2, "2": 4}, process_cpu_seconds=.8,
                     max_dispatch_lag_ns=60)
        result = merge_rows([row, other])
        self.assertEqual(result["clients"], 7)
        self.assertEqual(result["histogram"], {"1": 5, "2": 4})
        self.assertAlmostEqual(result["process_cpu_seconds"], 1.4)
        self.assertEqual(result["max_worker_cpu_seconds"], .8)
        self.assertEqual(result["max_dispatch_lag_ns"], 60)
