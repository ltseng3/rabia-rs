"""Bootstrap planning tests: never run real sudo, apt or rustup in CI."""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT=pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"experiments"))
from bootstrap import bootstrap, package_script, rust_script, TOOLCHAIN
from cluster import Topology

class TestBootstrap(unittest.TestCase):
    def setUp(self):
        self.three=Topology.load(ROOT/"experiments/topologies/apt5_three.json")
        self.five=Topology.load(ROOT/"experiments/topologies/apt5_five.json")

    def test_shell_syntax_and_pin(self):
        for script in (package_script(("python3","rsync")),rust_script()):
            subprocess.run(["bash","-n"],input=script,text=True,check=True)
        import tomllib
        self.assertEqual(TOOLCHAIN,tomllib.loads((ROOT/"rust-toolchain.toml").read_text())["toolchain"]["channel"])
        self.assertIn("--default-toolchain none",rust_script())
        self.assertIn("--no-modify-path",rust_script())

    def test_packages_already_installed_never_call_sudo(self):
        with tempfile.TemporaryDirectory() as d:
            p=pathlib.Path(d)
            for name,body in {
                "dpkg-query":"printf 'install ok installed'",
                "sudo":"exit 99",
                "python3":"exit 0",
            }.items():
                f=p/name
                f.write_text("#!/bin/sh\n"+body+"\n")
                f.chmod(0o755)
            result=subprocess.run(["bash"],input=package_script(("python3","rsync")),
                text=True,capture_output=True,env=dict(os.environ,PATH=f"{d}:/usr/bin:/bin"))
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertIn("already installed",result.stdout)

    def test_only_missing_packages_installed(self):
        with tempfile.TemporaryDirectory() as d:
            p=pathlib.Path(d)
            for name,body in {
                "dpkg-query":'case "$3" in rsync) exit 1;; *) printf "install ok installed";; esac',
                "sudo":'printf "%s\\n" "$*" >> "$CALLS"',
                "python3":"exit 0",
            }.items():
                f=p/name
                f.write_text("#!/bin/sh\n"+body+"\n")
                f.chmod(0o755)
            calls=p/"calls"
            result=subprocess.run(["bash"],input=package_script(("python3","rsync")),
                text=True,capture_output=True,env=dict(os.environ,PATH=f"{d}:/usr/bin:/bin",CALLS=str(calls)))
            self.assertEqual(result.returncode,0,result.stderr)
            lines=calls.read_text().splitlines()
            self.assertEqual(len(lines),3)
            self.assertTrue(lines[-1].endswith("install -y --no-install-recommends rsync"))

    def test_role_union_and_report(self):
        remote=mock.Mock()
        remote.command.return_value="OK"
        with tempfile.TemporaryDirectory() as d:
            out=pathlib.Path(d)
            bootstrap(remote,[self.three],out)
            report=json.loads((out/"setup.json").read_text())
            self.assertEqual(len(report),5)
            self.assertEqual([i for i,r in report.items() if r["rust"]=="OK"],["0","1","2"])
            self.assertEqual(remote.command.call_count,8)
            remote.reset_mock()
            bootstrap(remote,[self.three,self.five],out)
            self.assertEqual(remote.command.call_count,10)
            report=json.loads((out/"setup.json").read_text())
            self.assertTrue(all(r["rust"]=="OK" for r in report.values()))

    def test_failure_logs_and_skips_failed_host(self):
        remote=mock.Mock()
        def command(n,script,**kwargs):
            if n.id==1:
                raise RuntimeError("sudo denied")
            return "OK"
        remote.command.side_effect=command
        with tempfile.TemporaryDirectory() as d:
            out=pathlib.Path(d)
            with self.assertRaisesRegex(RuntimeError,"bootstrap failed on nodes"):
                bootstrap(remote,[self.three],out)
            report=json.loads((out/"setup.json").read_text())
            self.assertEqual(report["1"]["packages"],"FAILED")
            self.assertEqual(report["1"]["rust"],"skipped")
            self.assertIn("sudo denied",(out/"setup-1-packages.log").read_text())
            self.assertEqual(report["2"]["rust"],"OK")

if __name__=="__main__":
    unittest.main()
