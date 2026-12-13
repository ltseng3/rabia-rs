import json
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))
from cluster import Remote, Topology
from run import cases, client_plan, server_env, stop_node, start_node, status
from metrics import summarize, protocol_samples, queue_drops

class TestExperiments(unittest.TestCase):
    def setUp(self):
        self.topo=Topology.load(ROOT/"experiments/topologies/apt8_three_matched.json")
        self.five=Topology.load(ROOT/"experiments/topologies/apt8_five.json")
        self.suite=json.loads((ROOT/"experiments/suites/quick.json").read_text())

    def test_topologies(self):
        self.assertEqual(self.topo.replicas,(1,2,3))
        self.assertEqual(self.five.replicas,(1,2,3,4,5))
        self.assertEqual(self.topo.clients,self.five.clients)
        self.assertEqual(self.topo.by_id(4).role,"controller")
        self.assertEqual(self.five.by_id(4).role,"replica")
        self.assertEqual(self.five.config(42,7).splitlines(),
            ["42","7"]+[f"10.10.1.{i}:7000 10.10.1.{i}:8000" for i in range(1,6)])
        self.assertEqual(len(cases(self.suite,self.topo)),6)

    def test_client_id_and_replica_balance(self):
        plan=client_plan(self.topo,32)
        ids=[i+1 for offset,count in plan.values() for i in range(offset,offset+count)]
        self.assertEqual(ids,list(range(1,33)))
        self.assertEqual([c for _,c in plan.values()],[11,11,10])
        self.assertEqual([sum((i-1)%3==r for i in ids) for r in range(3)],[11,11,10])

    def test_reject_excess_and_bad_config(self):
        with self.assertRaises(ValueError):
            cases(dict(self.suite,total_clients=[4096]),self.topo)
        with self.assertRaises(ValueError):
            cases(dict(self.suite,pipeline_lanes=[0]),self.topo)
        with self.assertRaises(ValueError):
            cases(dict(self.suite,transport_batches=[1]),self.topo)
        with tempfile.TemporaryDirectory() as d:
            p=pathlib.Path(d)/"topo.json"
            obj=json.loads((ROOT/"experiments/topologies/apt8_five.json").read_text())
            obj["clients"]=[6,6,7,8]
            p.write_text(json.dumps(obj))
            with self.assertRaises(ValueError): Topology.load(p)

    def test_role_and_env(self):
        case=cases(self.suite,self.topo)[0]
        self.assertEqual(server_env(case)["RABIA_PIPELINE_LANES"],"8")
        self.assertEqual(server_env(case)["RABIA_CONSENSUS_BATCH"],"4")
        remote=Remote("user",local_node_id=4)
        with mock.patch("cluster.subprocess.run",return_value=mock.Mock(returncode=0,stdout="ok")) as m:
            remote.command(self.topo.by_id(4),"printf ok")
            self.assertEqual(m.call_args.args[0],["bash","-lc","printf ok"])
            remote.command(self.topo.by_id(1),"printf ok")
            self.assertIn("user@10.10.1.1",m.call_args.args[0])

    def test_pooled_histogram(self):
        case=cases(self.suite,self.topo)[0]
        def record(n,h):
            count=sum(h.values())
            return dict(node=n,trial_id="x",clients=32,measurement_seconds=5,
                        errors=0,bin_ns=10000,completed=count,reads=count,writes=0,
                        start_late_ns=1,scheduled_measurement_ns=42,late=1,
                        drain_ns=0,process_cpu_seconds=1,histogram=h)
        rows=[record(6,{"0":100}),record(7,{"100":1}),record(8,{"200":1})]
        s=summarize(case,rows,{6:32,7:32,8:32},"x")
        self.assertAlmostEqual(s["ops_per_second"],20.4)
        self.assertEqual(s["p50_ms"],.01)
        self.assertEqual(s["p99_ms"],1.01)
        with self.assertRaises(ValueError):
            summarize(case,rows[:2],{6:32,7:32,8:32},"x")
        rows[0]["completed"]=101
        with self.assertRaises(ValueError):
            summarize(case,rows,{6:32,7:32,8:32},"x")

    def test_protocol_parse(self):
        log="rabia_stats replica=0 applied=12 merged=13\nreplica 0: outbound queue drops (cumulative): 19\n"
        self.assertEqual(protocol_samples(log)[0]["merged"],13)
        self.assertEqual(queue_drops(log),19)

    def test_local_process_lifecycle(self):
        remote=Remote("user",local_node_id=4)
        node=self.topo.by_id(4)
        with tempfile.TemporaryDirectory() as d:
            # The watchdog command contains a unique trial path.
            start_node(remote,node,d,["python3","-c","import time; time.sleep(30)",d+"/token"],40)
            self.assertEqual(status(remote,node,d),"RUNNING")
            stop_node(remote,node,d)
            # A dead watchdog may remain as a zombie; its command line is empty.
            pid=int((pathlib.Path(d)/"pid").read_text())
            cmdline=pathlib.Path(f"/proc/{pid}/cmdline")
            self.assertTrue(not cmdline.exists() or not cmdline.read_bytes())
            stop_node(remote,node,d)

if __name__=="__main__": unittest.main()
