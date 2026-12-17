import contextlib
import csv
import hashlib
import io
import json
import pathlib
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

ROOT=pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"experiments"))
from cluster import Remote, Topology
from metrics import queue_drops, replica_summary, summarize
from run import archive_results, print_summary, cases, server_env, main, summarize_case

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
            self.assertIn(hashlib.sha256(archive.read_bytes()).hexdigest(), stream.getvalue())
            with self.assertRaises(FileExistsError):
                archive_results(out,Remote("tsengle"),t.by_id(4))

    def test_download_selects_only_the_requested_archive(self):
        # OpenSSH's direct SFTP mode exercises its real remote path expansion
        # without credentials, a network connection or a running SSH daemon.
        server = "/usr/lib/openssh/sftp-server"
        if not (shutil.which("scp") and pathlib.Path(server).is_file()):
            self.skipTest("OpenSSH scp and sftp-server required")
        topo = Topology.load(ROOT / "experiments/topologies/apt5_three.json")
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            out = root / "today's run [12]"
            out.mkdir()
            (out / "summary.csv").write_text("status\nOK\n")
            (root / "today's run 1.tar.gz").write_text("wrong file")
            dest = root / "local"
            dest.mkdir()
            stream = io.StringIO()
            with contextlib.redirect_stdout(stream):
                archive = archive_results(out, Remote("alice", "/private/key"), topo.by_id(1))
            argv = shlex.split(stream.getvalue().splitlines()[-1])
            self.assertEqual(argv[0], "scp")
            self.assertEqual(argv[-1], ".")
            self.assertTrue(argv[1].startswith("alice@apt033.apt.emulab.net:/"))
            self.assertNotIn("/private/key", stream.getvalue())
            subprocess.run(["scp", "-D", server, *argv[1:]], cwd=dest, check=True, timeout=10)
            self.assertEqual(list(dest.iterdir()), [dest / archive.name])
            self.assertEqual((dest / archive.name).read_bytes(), archive.read_bytes())

    def test_archive_error_leaves_no_partial_file_or_command(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt5_three.json")
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d) / "results"
            out.mkdir()
            stream = io.StringIO()
            with mock.patch("tarfile.TarFile.add", side_effect=OSError("disk full")), \
                    contextlib.redirect_stdout(stream), self.assertRaisesRegex(OSError, "disk full"):
                archive_results(out, Remote("user"), topo.by_id(4))
            self.assertEqual(list(out.parent.iterdir()), [out])
            self.assertNotIn("scp", stream.getvalue())

    def test_missing_sample_is_distinct_from_zero(self):
        self.assertIsNone(queue_drops(""))
        self.assertEqual(queue_drops("rabia_stats replica=1 outbound_drops=0\n"), 0)
        self.assertEqual(queue_drops("rabia_stats replica=1 outbound_drops=10\n"
                                     "replica 1: outbound queue drops (cumulative): 14\n"), 14)
        result = replica_summary((0, 1, 2), [dict(node=0, applied=8, installed=0, empty=0)],
                                 {0: 0, 1: 5, 2: None})
        self.assertNotIn("reported_drops", result)
        self.assertNotIn("sampled_applied_spread", result)
        self.assertNotIn("sampled_r0_empty_pct", result)
        self.assertEqual(result["sampled_r0_slots"], 0)

    def test_clean_summary(self):
        stream=io.StringIO()
        with contextlib.redirect_stdout(stream):
            print_summary([dict(replicas=3,status="OK",ops_per_second=190768.4,p99_ms=88.74),
                           dict(replicas=5,status="FAILED",error="timeout")],2)
        self.assertIn("1/2 attempted",stream.getvalue())
        self.assertIn("190,768",stream.getvalue())
        self.assertIn("timeout",stream.getvalue())

    def test_spreader_summary_uses_peaks_and_last_counters(self):
        stats = replica_summary((0, 1), [
            dict(node=0, staged_batches=12, spreader_acks=2, spreader_released=1, spreader_fetches=0),
            dict(node=0, staged_batches=3, spreader_acks=7, spreader_released=4, spreader_fetches=0),
            dict(node=1, staged_batches=4, spreader_acks=8, spreader_released=6, spreader_fetches=1),
        ], {})
        self.assertEqual(stats["sampled_peak_staged_batches"], 12)
        self.assertEqual(stats["sampled_spreader_acks"], 15)
        self.assertEqual(stats["sampled_spreader_released"], 10)
        stream = io.StringIO()
        with contextlib.redirect_stdout(stream):
            print_summary([dict(status="OK", batch_spreader=1, **stats)], 1)
        self.assertIn("Batch spreader", stream.getvalue())
        self.assertIn("ACKs counted", stream.getvalue())

    def test_idle_grace_summary_uses_resolved_waits_across_replicas(self):
        stats = replica_summary((0, 1), [
            dict(node=0, idle_grace_started=5, idle_grace_ready=2, idle_grace_early_ready=1,
                 idle_grace_expired=1, idle_grace_learned=0, idle_grace_wait_ns=120000,
                 idle_grace_overrun_ns=10000),
            dict(node=1, idle_grace_started=1, idle_grace_ready=0, idle_grace_early_ready=0,
                 idle_grace_expired=0, idle_grace_learned=1, idle_grace_wait_ns=20000,
                 idle_grace_overrun_ns=0),
        ], {})
        self.assertEqual(stats["sampled_idle_grace_started"], 6)
        self.assertEqual(stats["sampled_idle_grace_early_ready"], 1)
        self.assertEqual(stats["sampled_idle_grace_wait_us"], 35)
        self.assertEqual(stats["sampled_idle_grace_overrun_us"], 2.5)
        stream = io.StringIO()
        with contextlib.redirect_stdout(stream):
            print_summary([dict(status="OK", idle_grace_us=0),
                           dict(status="OK", idle_grace_us=50, **stats)], 2)
        self.assertIn("Grace µs", stream.getvalue())
        self.assertIn("Early real", stream.getvalue())
        self.assertIn("35.0", stream.getvalue())

    def test_idle_proposal_report_separates_idle_and_mvc_empty(self):
        stats = replica_summary((0, 1), [
            dict(node=0, installed=40, empty=8, idle=2, merged=38, demand=42, peak_buffered=6),
            dict(node=1, installed=40, empty=8, idle=2, merged=39, demand=42, peak_buffered=7),
        ], {})
        self.assertEqual(stats["sampled_r0_idle_pct"], 5)
        self.assertEqual(stats["sampled_r0_mvc_empty_pct"], 15)
        self.assertEqual(stats["sampled_r0_demand_gap"], 4)
        stream = io.StringIO()
        with contextlib.redirect_stdout(stream):
            print_summary([dict(status="OK", idle_proposals=1, **stats),
                           dict(status="OK", idle_proposals=0)], 2)
        self.assertIn("Idle on", stream.getvalue())
        self.assertIn("MVC empty %", stream.getvalue())
        self.assertIn("15.00", stream.getvalue())

    def test_queue_capacity(self):
        t=Topology.load(ROOT/"experiments/topologies/apt5_three.json")
        suite=json.loads((ROOT/"experiments/suites/quick.json").read_text())
        self.assertEqual(server_env(cases(suite,t)[0])["RABIA_QUEUE_CAPACITY"],"65536")
        suite["queue_capacity"]=262144
        self.assertEqual(server_env(cases(suite,t)[0])["RABIA_QUEUE_CAPACITY"],"262144")
        suite["queue_capacity"]=262145
        with self.assertRaises(ValueError):
            cases(suite,t)


class TestCollectedSweep(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = pathlib.Path(temp.name) / "sweep"
        self.topo = Topology.load(ROOT / "experiments/topologies/apt5_three.json")
        suite = json.loads((ROOT / "experiments/suites/quick.json").read_text())
        self.case = cases(suite, self.topo)[0]

    def trial(self, remote, topo, case, remote_dir, output, *args):
        trial_id = f"n{len(topo.replicas)}"
        folder = output / trial_id
        folder.mkdir()
        manifest = dict(case=case, trial_id=trial_id, errors=[], cleanup_errors=[],
                        collection_errors=[], execution_complete=True, start_ns=42)
        return folder, manifest

    def record(self, node, trial_id):
        count = 99 if node == 3 else 1
        return dict(node=node, trial_id=trial_id, clients=48, measurement_seconds=5,
                    errors=0, bin_ns=10000, completed=count, reads=count, writes=0,
                    late=2, start_late_ns=1, scheduled_measurement_ns=4_000_000_042,
                    drain_ns=1_500_000, process_cpu_seconds=1, histogram={str(node): count})

    def write_logs(self, replicas, missing=None):
        trial_id = f"n{replicas}"
        for node in range(replicas):
            folder = self.out / "raw" / f"node-{node}" / trial_id / "server"
            folder.mkdir(parents=True)
            (folder / "node.log").write_text(
                f"rabia_stats replica={node} applied=9 outbound_drops=1 ingress_waits=0\n"
                f"rabia_stats replica={node} applied={20 + node} outbound_drops=2 ingress_waits=3 "
                f"catchup_requests=4 catchup_decisions=5 future_buffered={node}\n")
        for node in (3, 4):
            if node == missing:
                continue
            folder = self.out / "raw" / f"node-{node}" / trial_id / "client"
            folder.mkdir(parents=True)
            record = self.record(node, trial_id)
            (folder / "node.log").write_text("READY\nRESULT " + json.dumps(record) + "\n")
            (folder / "exit").write_text("0\n")

    def test_main_archives_valid_and_failed_trials_with_matching_stdout(self):
        # Only the remote work and source deployment are substituted. Exercise
        # the actual CLI, post-collection validation, CSV, stdout and gzip file.
        def collect(*args):
            self.write_logs(3)
            self.write_logs(5, missing=3)
            return {}

        inventory = {n: dict(data_interface="eth0", data_link_type="ether") for n in range(5)}
        argv = ["run.py", "--max-trials", "1", "--out", str(self.out), "--ssh-user", "alice"]
        stream = io.StringIO()
        with mock.patch.object(sys, "argv", argv), mock.patch("run.subprocess") as commands, \
                mock.patch.object(Remote, "command", return_value="1234"), \
                mock.patch.object(Remote, "deploy"), mock.patch("run.preflight", return_value=inventory), \
                mock.patch("run.require_space") as disk_check, \
                mock.patch("run.cleanup_collected") as cleanup, \
                mock.patch("run.clock_check", return_value={}), mock.patch("run.run_case", self.trial), \
                mock.patch("run.collect_sweep", collect), contextlib.redirect_stdout(stream):
            commands.check_output.return_value = "a" * 40
            self.assertEqual(main(), 1)
            disk_check.assert_called_once()
            cleanup.assert_not_called()

        archive = self.out.with_suffix(".tar.gz")
        with tarfile.open(archive, "r:gz") as tar:
            report = tar.extractfile("sweep/summary.txt").read().decode()
            csv_text = tar.extractfile("sweep/summary.csv").read().decode()
            self.assertIn("sweep/raw/node-4/n5/server/node.log", tar.getnames())
            manifest = json.load(tar.extractfile("sweep/n5/manifest.json"))
        self.assertIn(report, stream.getvalue())
        self.assertIn("1/2 attempted trials passed", report)
        self.assertIn("FAILED run 2", report)
        self.assertIn("node 3/client", report)
        self.assertIn(f"scp alice@apt030.apt.emulab.net:{archive} .", stream.getvalue())
        first, second = csv.DictReader(io.StringIO(csv_text))
        self.assertEqual((first["status"], second["status"]), ("OK", "FAILED"))
        self.assertEqual(float(first["ops_per_second"]), 20)
        self.assertEqual(float(first["p99_ms"]), 0.04)
        self.assertEqual(first["late"], "4")
        self.assertEqual(first["sampled_applied_spread"], "2")
        self.assertEqual(first["sampled_max_future"], "2")
        self.assertEqual(first["reported_drops"], "6")
        self.assertEqual(first["sampled_ingress_waits"], "9")
        self.assertEqual(second["ops_per_second"], "")
        self.assertEqual(second["sampled_catchup_requests"], "20")
        self.assertEqual(second["sampled_catchup_decisions"], "25")
        self.assertFalse(manifest["valid"])
        self.assertEqual(manifest["summary"]["status"], "FAILED")

    def test_bad_client_counters_fail_validation(self):
        for changes in (dict(late=-1), dict(drain_ns=-1), dict(reads=100, writes=-1),
                        dict(process_cpu_seconds=float("nan")), dict(errors=False),
                        dict(histogram={"3": 99, "03": 99})):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                record = self.record(3, "bad") | changes
                summarize(self.case, [record], {3: 48}, "bad")

    def test_swapped_hosts_and_wrong_common_schedule_fail(self):
        for swap in (True, False):
            with self.subTest(swap=swap):
                self.out.mkdir()
                folder, manifest = self.trial(None, self.topo, self.case, "", self.out)
                self.write_logs(3)
                for node in self.topo.clients:
                    path = self.out / "raw" / f"node-{node}" / "n3/client/node.log"
                    record = self.record(7 - node if swap else node, "n3")
                    if not swap:
                        record["scheduled_measurement_ns"] += 1
                    path.write_text("RESULT " + json.dumps(record))
                row = summarize_case(self.topo, folder, manifest, self.out, {})
                self.assertEqual(row["status"], "FAILED")
                self.assertIn("client host" if swap else "controller schedule", row["error"])
                self.assertNotIn("ops_per_second", row)
                self.assertEqual(row["reported_drops"], 6)
                shutil.rmtree(self.out)
