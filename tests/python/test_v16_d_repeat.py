import pathlib
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))
from v16_point_compare import effective_sample_every, profile_cost, rotated


class TestDRepeat(unittest.TestCase):
    def test_sampling_plan_preserves_high_rate_and_increases_low_rate_coverage(self):
        self.assertEqual(effective_sample_every(256, 1_300_000, 5, 128), 256)
        self.assertEqual(effective_sample_every(256, 10_000, 5, 128), 6)
        self.assertEqual(effective_sample_every(256, 1, 5, 128), 1)
        self.assertEqual(effective_sample_every(1, 1_300_000, 5, 128), 1)

    def test_rotation_balances_each_position_across_full_cycle(self):
        arms = list(range(5))
        orders = [rotated(arms, rep, 2) for rep in range(5)]
        for position in range(5):
            self.assertEqual({order[position] for order in orders}, set(arms))

    def test_cpu_summary_rejects_incomplete_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            trial = root / "trial"
            trial.mkdir()
            threads = trial / "profile-threads.csv"
            coverage = trial / "profile-coverage.csv"
            threads.write_text("node,thread,cpu_pct\n" + "".join(
                f"{n},rabia-apply,50\n{n},other,150\n" for n in range(3)))
            coverage.write_text("node,omitted_threads\n0,0\n1,0\n2,1\n")
            self.assertEqual(profile_cost(root, 1_000_000), dict(
                server_cpu_us_per_op=6, apply_cpu_us_per_op=1.5,
                max_apply_cpu_pct=50, omitted_profile_threads=1))
            coverage.write_text("node,omitted_threads\n0,0\n1,0\n")
            with self.assertRaises(ValueError):
                profile_cost(root, 1_000_000)
