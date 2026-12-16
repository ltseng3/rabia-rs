import json
import dataclasses
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))
from cluster import Remote, Topology, discover_ipoib
from run import (cases, client_plan, server_env, stop_node, start_node, status,
                 target_plan, execute_sweep, wait_for, resolve_topologies, summarize_case)
from metrics import summarize, protocol_samples, queue_drops, replica_summary

class TestExperiments(unittest.TestCase):
    def setUp(self):
        self.topo=Topology.load(ROOT/"experiments/topologies/apt8_three_matched.json")
        self.five=Topology.load(ROOT/"experiments/topologies/apt8_five.json")
        self.suite=json.loads((ROOT/"experiments/suites/quick.json").read_text())

    def test_v16_diagnostics_are_local_and_validated(self):
        case = cases(self.suite, self.topo)[0]
        self.assertEqual(server_env(case)["RABIA_V16_SAMPLE_EVERY"], "0")
        self.assertEqual(server_env(case)["RABIA_V16_POOL_SNAPSHOT"], "0")
        case = cases(dict(self.suite, v16_sample_every=256, v16_pool_snapshot=1),
                     self.topo)[0]
        self.assertEqual(server_env(case)["RABIA_V16_SAMPLE_EVERY"], "256")
        self.assertEqual(server_env(case)["RABIA_V16_POOL_SNAPSHOT"], "1")
        for override in (dict(v16_sample_every=-1), dict(v16_sample_every=65537),
                         dict(v16_pool_snapshot=2)):
            with self.assertRaises(ValueError):
                cases(dict(self.suite, **override), self.topo)

    def test_all_members_and_recovery_clock(self):
        plan = cases(dict(self.suite, weak_mvc_all=[0, 1],
                          recovery_interval_ms=[200, 1000]), self.topo)
        self.assertEqual(len(plan), 24)
        self.assertEqual({(r["weak_mvc_all"], r["recovery_interval_ms"]) for r in plan},
                         {(0, 200), (0, 1000), (1, 200), (1, 1000)})
        for r in plan:
            env = server_env(r)
            self.assertEqual(env["RABIA_WEAK_MVC_ALL"], str(r["weak_mvc_all"]))
            self.assertEqual(env["RABIA_RECOVERY_INTERVAL_MS"], str(r["recovery_interval_ms"]))
        for override in (dict(weak_mvc_all=[2]), dict(recovery_interval_ms=[0])):
            with self.assertRaises(ValueError):
                cases(dict(self.suite, **override), self.topo)

    def test_future_consensus_diagnostics_accounting(self):
        first = dict(future_consensus_received=5, future_consensus_retained=3,
                     future_consensus_duplicates=1, future_consensus_dropped=1,
                     future_consensus_replayed=0, future_consensus_superseded=0,
                     future_consensus_buffered=3)
        last = dict(first, future_consensus_replayed=1,
                    future_consensus_superseded=1, future_consensus_buffered=1)
        samples = [dict(first, node=0), dict(first, node=1),
                   dict(last, node=0), dict(last, node=1)]
        summary = replica_summary([0, 1], samples, {0: 0, 1: 0})
        self.assertEqual(summary["sampled_future_consensus_received"], 10)
        self.assertEqual(summary["sampled_future_consensus_retained"], 6)
        self.assertEqual(summary["sampled_future_consensus_duplicates"], 2)
        self.assertEqual(summary["sampled_future_consensus_dropped"], 2)
        self.assertEqual(summary["sampled_future_consensus_replayed"], 2)
        self.assertEqual(summary["sampled_future_consensus_superseded"], 2)
        self.assertEqual(summary["sampled_future_consensus_buffered"], 1)
        self.assertEqual(summary["sampled_peak_future_consensus_buffered"], 3)
        self.assertNotIn("sampled_future_consensus_received",
                         replica_summary([0, 1], samples[:1], {}))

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
            cases(dict(self.suite,total_clients=[4097]),self.topo)
        with self.assertRaises(ValueError):
            cases(dict(self.suite,pipeline_lanes=[0]),self.topo)
        with self.assertRaises(ValueError):
            cases(dict(self.suite,transport_batches=[1],consensus_workers=[64]),self.topo)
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

    def test_spreader_suite_compares_modes_on_the_same_workload(self):
        suite = json.loads((ROOT / "experiments/suites/batch-spreader.json").read_text())
        plan = cases(suite, self.topo)
        self.assertEqual(len(plan), 8)
        for row in plan:
            self.assertEqual(server_env(row)["RABIA_BATCH_SPREADER"], str(row["batch_spreader"]))
        off = [dict(row, batch_spreader=1) for row in plan if not row["batch_spreader"]]
        self.assertEqual(off, [row for row in plan if row["batch_spreader"]])
        with self.assertRaises(ValueError):
            cases(dict(suite, batch_spreader=[2]), self.topo)

    def test_idle_grace_suite_interleaves_matched_trials(self):
        suite = json.loads((ROOT / "experiments/suites/idle-grace.json").read_text())
        plan = cases(suite, self.topo)
        self.assertEqual([(row["repeat"], row["idle_grace_us"]) for row in plan],
                         [(repeat, grace) for repeat in range(3) for grace in (0, 50)])
        for control, treatment in zip(plan[::2], plan[1::2], strict=True):
            self.assertEqual(dict(control, idle_grace_us=50), treatment)
            self.assertEqual(server_env(control)["RABIA_IDLE_GRACE_US"], "0")
            self.assertEqual(server_env(treatment)["RABIA_IDLE_GRACE_US"], "50")
            self.assertEqual(treatment["batch_spreader"], 1)
        with self.assertRaisesRegex(ValueError, "idle_grace_us"):
            cases(dict(suite, idle_grace_us=[-1]), self.topo)

    def test_idle_proposal_suite_counterbalances_pairs(self):
        suite = json.loads((ROOT / "experiments/suites/no-idle-proposals.json").read_text())
        plan = cases(suite, self.topo)
        self.assertEqual([(c["repeat"], c["idle_proposals"]) for c in plan],
                         [(0, 1), (0, 0), (1, 0), (1, 1)])
        for a, b in zip(plan[::2], plan[1::2], strict=True):
            self.assertEqual(dict(a, idle_proposals=b["idle_proposals"]), b)
        for case in plan:
            self.assertEqual(server_env(case)["RABIA_IDLE_PROPOSALS"], str(case["idle_proposals"]))
        with self.assertRaisesRegex(ValueError, "idle_proposals"):
            cases(dict(suite, idle_proposals=[2]), self.topo)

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

class TestFiveHost(unittest.TestCase):
    def setUp(self):
        self.three=Topology.load(ROOT/"experiments/topologies/apt5_three.json")
        self.five=Topology.load(ROOT/"experiments/topologies/apt5_five.json")
        self.suite=json.loads((ROOT/"experiments/suites/quick.json").read_text())

    def test_batch64_suite_compares_both_batches_at_each_lane_count(self):
        suite = json.loads((ROOT/"experiments/suites/batch64.json").read_text())
        for topo in (self.three, self.five):
            with self.subTest(replicas=len(topo.replicas)):
                plan = cases(suite, topo)
                self.assertEqual(
                    [(c["pipeline_lanes"], c["consensus_batch"]) for c in plan],
                    [(32, 32), (32, 64), (64, 32), (64, 64)],
                )
                for case in plan:
                    self.assertEqual(case["inflight"], 12_288)
                    self.assertLessEqual(case["max_inflight_per_replica"], 4096)
                    self.assertEqual(server_env(case)["RABIA_CONSENSUS_BATCH"],
                                     str(case["consensus_batch"]))
        self.assertEqual(cases(dict(suite, total_clients=[193]), self.three)[0]
                         ["max_inflight_per_replica"], 4160)
    def test_batch128_suite_changes_the_consensus_cap_only(self):
        suite = json.loads((ROOT / "experiments/suites/batch128.json").read_text())
        plan = cases(suite, self.three)
        self.assertEqual([(c["consensus_batch"], c["repeat"]) for c in plan],
                         [(64, 0), (64, 1), (128, 0), (128, 1)])
        for control, treatment in zip(plan[:2], plan[2:], strict=True):
            self.assertEqual(dict(control, consensus_batch=128), treatment)
            self.assertEqual(treatment["transport_batch"], 64)
            self.assertGreater(treatment["batch_wait_us"], 0)
            self.assertEqual(server_env(treatment)["RABIA_CONSENSUS_BATCH"], "128")
        for size in (65, 127, 128):
            self.assertEqual(cases(dict(suite, consensus_batches=[size]), self.three)[0]
                             ["consensus_batch"], size)
        with self.assertRaisesRegex(ValueError, "consensus_batches"):
            cases(dict(suite, consensus_batches=[129]), self.three)
        with self.assertRaisesRegex(ValueError, "transport_batches"):
            cases(dict(suite, transport_batches=[65]), self.three)

    def test_open_throughput_plan_uses_persistent_groups_and_generator_cores(self):
        suite = json.loads((ROOT/"experiments/suites/open-throughput.json").read_text())
        plan = cases(suite, self.three)
        self.assertEqual(len(plan), 10)
        self.assertEqual({c["transport_batch"] for c in plan}, {64})
        self.assertEqual({c["client_cores"] for c in plan}, {2})
        self.assertEqual({c["max_inflight_per_replica"] for c in plan}, {8192})
        with self.assertRaisesRegex(ValueError, "persistent transport groups"):
            cases(dict(suite, transport_batches=[0]), self.three)

    def test_exact_ssh_hosts_and_roles(self):
        self.assertEqual([n.ssh_host for n in self.five.nodes],[
            "apt036.apt.emulab.net","apt033.apt.emulab.net","apt031.apt.emulab.net",
            "apt029.apt.emulab.net","apt030.apt.emulab.net"])
        self.assertEqual(self.three.replicas,(0,1,2))
        self.assertEqual(self.five.replicas,(0,1,2,3,4))
        self.assertEqual(self.three.clients,self.five.clients)
        self.assertEqual(len(self.five.active()),5)
        self.assertEqual(self.five.by_id(4).role,"both")
        self.assertEqual(self.five.controller_node_id,4)
        for t in (self.three,self.five):
            self.assertEqual([n.tcp_ip for n in t.nodes],[f"10.10.1.{i}" for i in range(1,6)])
            self.assertEqual(t.config(1,2).splitlines(),["1","2"]+[f"10.10.1.{i+1}:7000 10.10.1.{i+1}:8000" for i in t.replicas])
        remote=mock.Mock()
        self.assertEqual(resolve_topologies(remote,[self.three,self.five]),[self.three,self.five])
        remote.command.assert_not_called()

    @staticmethod
    def interfaces(ip):
        return [{"link_type":"ether","flags":["UP"],"addr_info":[{"family":"inet","local":"10.10.1.254"}]},
                {"link_type":"infiniband","flags":["UP"],"addr_info":[{"family":"inet","local":ip}]}]

    def test_discovery_no_address_assumption(self):
        self.assertEqual(discover_ipoib(self.interfaces("10.10.1.27")),"10.10.1.27")
        with self.assertRaises(ValueError): discover_ipoib(self.interfaces("192.168.1.1"))
        with self.assertRaises(ValueError):
            discover_ipoib(self.interfaces("10.10.1.27")+self.interfaces("10.10.1.28"))
        remote=mock.Mock()
        remote.command.side_effect=lambda n,cmd:json.dumps(self.interfaces(f"10.10.1.{25-n.id}"))
        auto=[dataclasses.replace(t,nodes=tuple(dataclasses.replace(n,tcp_ip="auto") for n in t.nodes)) for t in (self.three,self.five)]
        with self.assertRaises(ValueError): auto[1].config(1,2)
        t3,t5=resolve_topologies(remote,auto)
        self.assertEqual(remote.command.call_count,5)
        self.assertEqual(t3.by_id(0).tcp_ip,"10.10.1.25")
        self.assertEqual(t5.by_id(4).tcp_ip,"10.10.1.21")
        self.assertIn("10.10.1.21:7000",t5.config(1,2))

    def test_remote_targets_and_waiter_budget(self):
        for t in (self.three,self.five):
            for count in (4,32,96,192):
                targets=target_plan(t,count)
                self.assertEqual(sum(map(len,targets.values())),count)
                for host,items in targets.items():
                    self.assertTrue(all(t.replicas[i]!=host for i in items))
                loads=[sum(v.count(i) for v in targets.values()) for i in range(len(t.replicas))]
                self.assertLessEqual(max(loads)-min(loads),2)
            self.assertEqual(len(cases(self.suite,t)),6)
            self.assertLessEqual(cases(self.suite,t)[0]["max_inflight_per_replica"],4096)

    def test_result_requires_actual_process_exit(self):
        remote=Remote("user",local_node_id=4)
        node=self.five.by_id(4)
        with tempfile.TemporaryDirectory() as d:
            folder=pathlib.Path(d)
            start_node(remote,node,d,["python3","-c",
                "import time;print('RESULT {}',flush=True);time.sleep(.6)",d+"/token"],10)
            import time
            deadline=time.monotonic()+3
            while "RESULT" not in (folder/"node.log").read_text():
                self.assertLess(time.monotonic(),deadline)
                time.sleep(.01)
            self.assertNotEqual(status(remote,node,d),"RESULT")
            while status(remote,node,d)!="RESULT":
                self.assertLess(time.monotonic(),deadline)
                time.sleep(.02)
            self.assertEqual((folder/"exit").read_text().strip(),"0")
            stop_node(remote,node,d)

    def test_all_trials_finish_before_any_bulk_transfer(self):
        plans=[[dict(replicas=3,repeat=0),dict(replicas=3,repeat=1)],[dict(replicas=5,repeat=0)]]
        calls=[]
        def run(remote,t,case,*args):
            calls.append(("run",case["replicas"],case["repeat"]))
            return pathlib.Path(str(len(calls))),dict(execution_complete=True,cleanup_errors=[],case=case)
        def collect(*args):
            calls.append(("collect",))
            return {}
        def summary(t,path,m,*args):
            return dict(**m["case"],status="OK")
        with tempfile.TemporaryDirectory() as d, \
                mock.patch("run.run_case",side_effect=run), \
                mock.patch("run.collect_sweep",side_effect=collect), \
                mock.patch("run.summarize_case",side_effect=summary):
            result=execute_sweep(mock.Mock(),[self.three,self.five],plans,
                self.five.active(),"/tmp/rabia-test",pathlib.Path(d),{},100,["replicas","repeat","status"])
            self.assertEqual(result,0)
            self.assertEqual(calls,[("run",3,0),("run",3,1),("run",5,0),("collect",)])
            self.assertEqual(len((pathlib.Path(d)/"summary.csv").read_text().splitlines()),4)

    def test_uncertain_cleanup_prevents_collection(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch("run.run_case",return_value=(pathlib.Path("x"),
                    dict(execution_complete=False,cleanup_errors=["not stopped"]))), \
                mock.patch("run.collect_sweep") as collect:
            result=execute_sweep(mock.Mock(),[self.three],[[{}]],self.three.active(),
                "/tmp/rabia-test",pathlib.Path(d),{},100,[])
            self.assertEqual(result,1)
            collect.assert_not_called()

    def test_bulk_collection_local_and_ssh(self):
        remote=Remote("user",local_node_id=4)
        with tempfile.TemporaryDirectory() as d:
            source=pathlib.Path(d)/"runs"
            source.mkdir()
            (source/"test.log").write_text("test")
            dest=pathlib.Path(d)/"archive"
            remote.collect_tree(self.five.by_id(4),str(source),dest)
            self.assertEqual((dest/"test.log").read_text(),"test")
            with mock.patch("cluster.subprocess.run") as call:
                remote.collect_tree(self.five.by_id(1),"/tmp/rabia-test/runs",dest)
                cmd=call.call_args.args[0]
                self.assertIn("user@apt033.apt.emulab.net:/tmp/rabia-test/runs/",cmd)

if __name__=="__main__": unittest.main()

