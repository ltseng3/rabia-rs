import csv
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))

from ceiling_sweep import RATES, Sweep, response_curve, sustained_seconds
from cluster import Topology
from run import MAX_OFFERED_OPS_S, cases


def row(rate, repeat, completed):
    return dict(status="OK", offered_ops_s=str(rate), repeat=str(repeat),
                ops_per_second=str(completed))


class CeilingSweepTests(unittest.TestCase):
    def test_rate_limit_and_full_plan(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt5_three.json")
        base = json.loads((ROOT / "experiments/suites/replica-profile.json").read_text())
        self.assertEqual(cases(base | dict(offered_ops_s=[MAX_OFFERED_OPS_S]), topo)[0]["offered_ops_s"],
                         2_200_000)
        with self.assertRaisesRegex(ValueError, "offered_ops_s"):
            cases(base | dict(offered_ops_s=[MAX_OFFERED_OPS_S + 1]), topo)

    def test_knee_requires_two_repetitions_below_target(self):
        rows = [row(rate, repeat, rate) for rate in RATES for repeat in range(2)]
        rows[2]["ops_per_second"] = "1010000"  # A single miss at 1.05M.
        self.assertEqual(response_curve(rows), [1_300_000])
        rows[4]["ops_per_second"] = rows[5]["ops_per_second"] = "1060000"
        self.assertEqual(response_curve(rows), [1_100_000, 1_200_000])
        rows[6]["status"] = "FAILED"
        self.assertEqual(response_curve(rows), [1_100_000, 1_300_000])

    def test_sustained_window_respects_observed_slot_use(self):
        self.assertEqual(sustained_seconds([{"sampled_r0_merged": "250000"}], 2), 25)
        self.assertEqual(sustained_seconds([{"sampled_r0_merged": "400000"}], 2), 18)
        with self.assertRaisesRegex(RuntimeError, "longer trial"):
            sustained_seconds([{"sampled_r0_merged": "700000"}], 2)

    def test_adaptive_plan_and_download_bundle(self):
        topology = ROOT / "experiments/topologies/apt5_three.json"
        topo = Topology.load(topology)
        with tempfile.TemporaryDirectory() as tmp:
            sweep = Sweep(Path(tmp), topology, False)
            run_plans = []

            def simulate(argv, **kwargs):
                out = Path(argv[argv.index("--out") + 1])
                suite = json.loads(Path(argv[argv.index("--suite") + 1]).read_text())
                trial_plan = cases(suite, topo)
                run_plans.append(trial_plan)
                out.mkdir()
                rows = []
                for case in trial_plan:
                    rate = case["offered_ops_s"]
                    if out.name == "01-rate":
                        completed = min(rate, 1_060_000)
                    else:
                        completed = min(rate, 850_000 + 25_000 * case["server_cores"]
                                        + 3000 * case["peer_workers"] - abs(case["total_clients"] - 192))
                    rows.append(dict(case, status="OK", sent_ops_s=completed,
                                     ops_per_second=completed, p99_ms=15, sampled_r0_merged=250_000))
                with (out / "summary.csv").open("w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=list(rows[0]))
                    writer.writeheader()
                    writer.writerows(rows)
                with tarfile.open(out.with_suffix(".tar.gz"), "w:gz") as t:
                    t.add(out / "summary.csv", arcname="summary.csv")
                return subprocess.CompletedProcess(argv, 0)

            with patch("ceiling_sweep.subprocess.run", side_effect=simulate):
                sweep.execute()
            sweep.publish(topo)
            self.assertEqual(sum(map(len, run_plans)), 40)
            self.assertEqual({r["offered_ops_s"] for r in run_plans[-1]}, {1_200_000})
            self.assertEqual({(r["server_cores"], r["peer_workers"], r["total_clients"],
                               r["duration_seconds"]) for r in run_plans[-1]}, {(10, 4, 192, 25)})
            with tarfile.open(Path(tmp) / "bundle.tar.gz") as t:
                with io.TextIOWrapper(t.extractfile("bundle/combined.csv")) as f:
                    self.assertEqual(len(list(csv.DictReader(f))), 40)
                self.assertEqual(sum(n.endswith(".tar.gz") for n in t.getnames()), 7)
