"""Controller checks that do not require CloudLab or a built executable."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))
import canonical_load as load


class CanonicalLoadControllerTest(unittest.TestCase):
    def test_case_bounds(self):
        self.assertEqual(load.case("4,32,16,8,mixed")["group"], 16)
        for text in ("0,32,16,8,mixed", "4,385,16,8,read",
                     "4,32,129,8,mixed", "4,32,16,4097,put",
                     "4,32,16,8,delete", "invalid"):
            with self.assertRaises(argparse.ArgumentTypeError):
                load.case(text)

    def test_result_requires_pass_and_consistent_counts(self):
        c = load.case("4,32,16,8,mixed")
        a = types.SimpleNamespace(seconds=5)
        bins = [0] * 4097
        bins[5] = 2
        row = dict(result="PASS", clients=32, group=16, value_bytes=8,
                   workload="Mixed", seconds=5, attempted_ops=48,
                   completed_ops=32, late_ops=0, busy_ops=16, too_large_ops=0,
                   group_histogram=bins)
        self.assertEqual(load.validate(json.dumps(row), c, a), row)
        for raw in ("exit 0", json.dumps(dict(row, completed_ops=0)),
                    json.dumps(dict(row, attempted_ops=49)),
                    json.dumps(row) + "\n" + json.dumps(row)):
            with self.assertRaises(RuntimeError):
                load.validate(raw, c, a)

    def test_dry_run_does_not_create_directory(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "never-created"
            result = subprocess.run(
                [sys.executable, str(ROOT / "experiments/canonical_load.py"),
                 "--out", str(out), "--case", "4,32,16,8,mixed"],
                check=True, capture_output=True, text=True)
            self.assertFalse(json.loads(result.stdout)["execute"])
            self.assertFalse(out.exists())

    def test_cleanup_checks_unique_executable_identity(self):
        with patch.object(load, "remote") as remote:
            load.cleanup_remote("host", "/tmp/unique-trial")
        host, script = remote.call_args.args
        self.assertEqual(host, "host")
        self.assertIn("readlink /proc/$p/exe", script)
        self.assertIn('= "$d/replica"', script)
        self.assertNotIn("pkill", script)
        self.assertIn('if same; then kill -TERM "$p"; fi', script)

    def test_timeout_keeps_partial_evidence(self):
        with tempfile.TemporaryDirectory() as td:
            log = Path(td) / "partial.log"
            with self.assertRaises(subprocess.TimeoutExpired):
                load.run([sys.executable, "-c",
                          "import time; print('started', flush=True); time.sleep(30)"],
                         timeout=0.5, output=log)
            self.assertIn("started", log.read_text())


if __name__ == "__main__":
    unittest.main()
