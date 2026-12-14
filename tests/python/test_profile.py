import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "experiments"))
from profile_run import parse_stat
from profile_summary import STAGES, queue_rows, thread_rows


class TestReplicaProfile(unittest.TestCase):
    def test_linux_stat_preserves_thread_name_and_identity(self):
        fields = ["R", *map(str, range(1, 21))]
        task = parse_stat("312 (lane ) worker) " + " ".join(fields))
        self.assertEqual(task, dict(tid=312, name="lane ) worker", start_ticks=19, cpu_ticks=23))

    def test_thread_rates_availability_and_reused_tid(self):
        meta = dict(pid=10, ticks_per_second=100, schedstats=None, begin_ns=50, duration_ns=10**9)

        def t(tid, start, ticks, delay):
            return dict(tid=tid, start_ticks=start, name="lane", cpu_ticks=ticks, run_delay_ns=delay)

        records = [
            meta,
            dict(offset_ns=0, threads=[t(10, 1, 4, 0), t(11, 2, 100, 5), t(12, 1, 30, 50)]),
            dict(offset_ns=10**9, threads=[t(10, 1, 79, 2_000_000), t(11, 3, 11, 0), t(12, 1, 33, 50)]),
            dict(sampler_cpu_ns=2_000_000),
        ]
        rows, coverage = thread_rows(records, 50, 10**9)
        self.assertEqual([(r["tid"], r["cpu_pct"], r["runnable_wait_ms"]) for r in rows],
                         [(10, 75.0, 2.0), (12, 3.0, None)])
        self.assertEqual(coverage["omitted_threads"], 2)
        self.assertAlmostEqual(coverage["sampler_cpu_pct"], .2)
        meta["schedstats"] = 0
        self.assertTrue(all(r["runnable_wait_ms"] is None for r in thread_rows(records, 50, 10**9)[0]))
        with self.assertRaisesRegex(ValueError, "controller schedule"):
            thread_rows(records, 51, 10**9)
        with self.assertRaisesRegex(ValueError, "missing endpoint"):
            thread_rows(records[:-1], 50, 10**9)

    def test_queue_rates_and_peaks_use_only_samples_in_measurement(self):
        def row(stamp, count, pending):
            fields = {f"q_{s}_count": count for s in STAGES} | {f"q_{s}_ns": count * 12_500 for s in STAGES}
            return dict(profile_unix_ns=stamp, pending_batches=pending, merged=9, applied=5, **fields)

        rows, peaks = queue_rows([row(99, 10, 99), row(100, 100, 2), row(150, 121, 4), row(200, 260, 12)],
                                 100, 100)
        self.assertEqual([r["handoff"] for r in rows], list(STAGES))
        self.assertTrue(all(r["observations"] == 21 and r["mean_us"] == 12.5 for r in rows))
        self.assertEqual(peaks["peak_pending_batches"], 4)
        self.assertEqual(peaks["peak_apply_lag_slots"], 4)
        with self.assertRaisesRegex(ValueError, "fewer than two"):
            queue_rows([row(99, 10, 99), row(150, 120, 4)], 100, 100)

        legacy = [row(100, 100, 2), row(150, 121, 4)]
        for sample in legacy:
            del sample["q_reply_count"], sample["q_reply_ns"]
        rows, _ = queue_rows(legacy, 100, 100)
        self.assertEqual([r["handoff"] for r in rows], list(STAGES[:-1]))
        legacy[0]["q_reply_count"] = 1
        with self.assertRaises(KeyError):
            queue_rows(legacy, 100, 100)
