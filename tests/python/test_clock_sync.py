import pathlib
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT=pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"experiments"))
from clock_sync import PROBE, ClockCheckError, probe_bounds, require_tolerance
from cluster import Remote, Topology
from run import clock_check, execute_sweep

class TestClockSync(unittest.TestCase):
    def setUp(self):
        self.topo=Topology.load(ROOT/"experiments/topologies/apt5_three.json")

    def test_startup_delay_excluded(self):
        # Same host clock, but simulate a slow SSH connection setup.
        code="import time;time.sleep(.6)\n"+PROBE
        start=time.monotonic()
        bounds=probe_bounds([sys.executable,"-u","-c",code])
        self.assertGreaterEqual(time.monotonic()-start,.6)
        self.assertLessEqual(bounds[0],0)
        self.assertGreaterEqual(bounds[1],0)
        require_tolerance(bounds,100)

    def test_actual_clock_skew_rejected(self):
        code=PROBE.replace("time.time_ns()","time.time_ns()+600_000_000")
        bounds=probe_bounds([sys.executable,"-u","-c",code])
        with self.assertRaises(ClockCheckError):
            require_tolerance(bounds,100)

    def test_bad_probe_and_timeout(self):
        with self.assertRaises(ClockCheckError):
            probe_bounds([sys.executable,"-u","-c","print('WRONG',flush=True)"])
        with self.assertRaises(ClockCheckError):
            probe_bounds([sys.executable,"-u","-c","import time; print('READY',flush=True);time.sleep(10)"],
                         sample_timeout=.05)

    def test_local_no_ssh_and_remote_attribution(self):
        remote=Remote("user",local_node_id=4)
        self.assertEqual(remote.clock_bounds(self.topo.by_id(4)),(0,0))
        with mock.patch("clock_sync.probe_bounds",return_value=(-1000,2000)) as p:
            result=clock_check(remote,[self.topo.by_id(3),self.topo.by_id(4)],100)
            self.assertEqual(result,{3:[-1000,2000],4:[0,0]})
            self.assertIn("user@apt029.apt.emulab.net",p.call_args.args[0])
        with mock.patch.object(remote,"clock_bounds",return_value=(-2_000_000,582_000_000)):
            with self.assertRaisesRegex(ClockCheckError,"node 3"):
                clock_check(remote,[self.topo.by_id(3)],100)

    def test_timing_failure_stops_sweep_but_collects_cleaned_trial(self):
        cases=[[dict(replicas=3,repeat=0),dict(replicas=3,repeat=1)]]
        m=dict(execution_complete=False,cleanup_errors=[],abort_sweep=True,case=cases[0][0])
        with tempfile.TemporaryDirectory() as d, \
                mock.patch("run.run_case",return_value=(pathlib.Path("failed"),m)) as run, \
                mock.patch("run.collect_sweep",return_value={}) as collect, \
                mock.patch("run.summarize_case",return_value=dict(replicas=3,repeat=0,status="FAILED")):
            result=execute_sweep(mock.Mock(),[self.topo],cases,self.topo.active(),
                "/tmp/rabia-clock-test",pathlib.Path(d),{},100,["replicas","repeat","status"])
            self.assertEqual(result,1)
            run.assert_called_once()
            collect.assert_called_once()

if __name__=="__main__":
    unittest.main()
