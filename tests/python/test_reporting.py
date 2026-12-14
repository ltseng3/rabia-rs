import contextlib
import io
import pathlib
import sys
import tarfile
import tempfile
import unittest

ROOT=pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"experiments"))
from cluster import Remote, Topology
from run import archive_results, print_summary, cases, server_env
import json

class TestReporting(unittest.TestCase):
    def test_archive_and_command(self):
        t=Topology.load(ROOT/"experiments/topologies/apt5_three.json")
        with tempfile.TemporaryDirectory() as d:
            out=pathlib.Path(d)/"run"
            out.mkdir()
            (out/"summary.csv").write_text("status\nOK\n")
            (out/"raw").mkdir()
            (out/"raw"/"log").write_text("example")
            stream=io.StringIO()
            with contextlib.redirect_stdout(stream):
                archive=archive_results(out,Remote("tsengle",local_node_id=4),t.by_id(4))
            with tarfile.open(archive) as f:
                self.assertEqual(f.extractfile("run/raw/log").read(),b"example")
                self.assertEqual(f.extractfile("run/summary.csv").read(),b"status\nOK\n")
            self.assertIn("scp tsengle@apt030.apt.emulab.net:",stream.getvalue())
            with self.assertRaises(FileExistsError):
                archive_results(out,Remote("tsengle"),t.by_id(4))
    def test_clean_summary(self):
        stream=io.StringIO()
        with contextlib.redirect_stdout(stream):
            print_summary([dict(replicas=3,status="OK",ops_per_second=190768.4,p99_ms=88.74),
                           dict(replicas=5,status="FAILED",error="timeout")],2)
        self.assertIn("1/2 attempted",stream.getvalue())
        self.assertIn("190,768",stream.getvalue())
        self.assertIn("timeout",stream.getvalue())
    def test_queue_capacity(self):
        t=Topology.load(ROOT/"experiments/topologies/apt5_three.json")
        suite=json.loads((ROOT/"experiments/suites/quick.json").read_text())
        self.assertEqual(server_env(cases(suite,t)[0])["RABIA_QUEUE_CAPACITY"],"65536")
        suite["queue_capacity"]=262144
        self.assertEqual(server_env(cases(suite,t)[0])["RABIA_QUEUE_CAPACITY"],"262144")
        suite["queue_capacity"]=262145
        with self.assertRaises(ValueError):
            cases(suite,t)
