import csv
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))

from cluster import Topology
from run import cases
from v16_2c6 import ARMS, ZERO_FIELDS, audit, plan_cases


class QualificationTests(unittest.TestCase):
    def setUp(self):
        suites = ROOT / "experiments/suites"
        self.c = json.loads((suites / "v16-point-capacity-c.json").read_text())
        self.d = json.loads((suites / "v16-point-capacity-d.json").read_text())
        self.topo = Topology.load(ROOT / "experiments/topologies/apt5_three.json")

    def test_default_plan_is_valid_matched_and_bounded(self):
        plan = plan_cases(self.c, self.d, 3, 5)
        for stage, count in (("capacity", 44), ("controls", 60)):
            selected = [x for x in plan if x[0] == stage]
            self.assertEqual(sum(len(x[-1]["offered_ops_s"]) for x in selected), count)
            for a, b in zip(selected[::2], selected[1::2], strict=True):
                self.assertEqual(a[:3], b[:3])
                self.assertEqual({(a[3], a[4]), (b[3], b[4])}, set(ARMS))
                self.assertEqual(dict(a[-1], name="same"), dict(b[-1], name="same"))
            for _, _, _, _, _, suite in selected:
                self.assertEqual(suite["duration_seconds"], 5)
                self.assertEqual(suite["repetitions"], 1)
                self.assertEqual(suite["retained_peer_bytes"], 1024**3)
                self.assertEqual(suite["v16_sample_every"], 0)
                self.assertEqual(len(cases(suite.copy(), self.topo)), len(suite["offered_ops_s"]))
        cap = [x for x in plan if x[:2] == ("capacity", "c")]
        self.assertNotEqual(cap[0][3], cap[2][3])

    def test_subsequent_candidate_carries_all_deferred_workloads(self):
        arms = (("baseline", "a" * 40), ("candidate", "b" * 40))
        plan = plan_cases(self.c, self.d, 3, 5, arms)
        controls = [x for x in plan if x[0] == "controls"]
        self.assertEqual(len(controls), 60)
        self.assertEqual({x[1] for x in controls}, {
            "keys-1k", "keys-16k", "keys-131k", "empty", "threshold-9",
            "heap-32", "heap-256", "heap-4096", "read-miss", "write-only",
        })
        self.assertEqual({(x[3], x[4]) for x in controls}, set(arms))

    def test_audit_validates_profiles_counts_and_flags(self):
        suite = dict(self.c, offered_ops_s=[1_300_000])
        case = cases(suite.copy(), self.topo)[0]
        row = dict(case, status="OK", ops_per_second=1_299_000,
                   **{key: 0 for key in ZERO_FIELDS})
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            sha = ARMS[0][1]
            (output / "source.json").write_text(json.dumps({"commit": sha}))
            (output / "binary-hashes.json").write_text(json.dumps(dict.fromkeys("012", "same")))
            trial = output / "trial"
            trial.mkdir()
            manifest = dict(case=case, summary=row, valid=True, execution_complete=True,
                            errors=[], collection_errors=[], cleanup_errors=[])
            def write_manifest():
                (trial / "manifest.json").write_text(json.dumps(manifest))
            write_manifest()
            for name, fields, data in (
                ("profile-threads.csv", ("node", "thread", "cpu_pct"),
                 [(str(i), "rabia-apply", 30) for i in range(3)]),
                ("profile-coverage.csv", ("node", "omitted_threads"),
                 [(str(i), 0) for i in range(3)]),
            ):
                with (trial / name).open("w", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(fields)
                    writer.writerows(data)
            for i in range(3):
                (trial / f"node-{i}-server.log").write_text(
                    "EXPERIMENT application_backend=v16-ordered-point\n"
                    "EXPERIMENT v16_sample_every=0 v16_pool_snapshot=0\n"
                    "rabia_stats executed=100 applied=10 retained_peer_charged_bytes=1024 "
                    "retained_client_charged_bytes=512\n")
            result = audit(output, sha, suite)[0]
            self.assertAlmostEqual(result["busiest_apply_ns_per_op"], 30e7 / 1_299_000)
            self.assertEqual(result["evidence_flags"], "")
            row["unknown"] = 1
            write_manifest()
            self.assertEqual(audit(output, sha, suite)[0]["evidence_flags"], "unknown")
            manifest["cleanup_errors"] = ["uncertain"]
            write_manifest()
            with self.assertRaisesRegex(ValueError, "invalid manifest"):
                audit(output, sha, suite)
