import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))

from deployment_cleanup import (
    MIN_FREE, check_inactive, cleanup_collected, process_references, reclaim,
    require_space, require_visible_commands, targets,
)

SHA = "a" * 40
NAME = "rabia-aaaaaaaaaaaa-20261217T010101Z-1234abcd"


class DeploymentCleanupTests(unittest.TestCase):
    def make_deployment(self, root):
        deployment = root / NAME
        deployment.mkdir()
        (deployment / "Cargo.toml").write_text("source")
        (deployment / "runs").mkdir()
        (deployment / "runs" / "server.log").write_text("evidence")
        (deployment / "target").mkdir()
        (deployment / "target" / "binary").write_bytes(b"generated")
        return deployment

    def test_preview_and_remove_preserve_source_and_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            deployment = self.make_deployment(root)
            other = root / "rabia-custom" / "target"
            other.mkdir(parents=True)
            external = root / "external"
            external.mkdir()
            (external / "keep").write_text("outside")
            (deployment / "target" / "link").symlink_to(external, target_is_directory=True)
            with mock.patch("deployment_cleanup.process_references", return_value=[]), \
                 mock.patch("deployment_cleanup.mount_paths", return_value=[]):
                preview = reclaim(root)
                self.assertEqual(preview["candidates"], [str(deployment / "target")])
                self.assertEqual(preview["removed"], [])
                self.assertTrue((deployment / "target" / "binary").is_file())
                result = reclaim(root, apply=True)
                self.assertEqual(result["removed"], preview["candidates"])
                self.assertFalse((deployment / "target").exists())
                self.assertEqual(reclaim(root, NAME, apply=True)["removed"], [])
            self.assertEqual((deployment / "Cargo.toml").read_text(), "source")
            self.assertEqual((deployment / "runs" / "server.log").read_text(), "evidence")
            self.assertTrue(other.is_dir())
            self.assertEqual((external / "keep").read_text(), "outside")

    def test_refuses_symlink_active_and_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            deployment = self.make_deployment(root)
            target = deployment / "target"
            for refs, mounts in (
                ([("100", [str(target / "binary")])], []),
                ([("101", [str(deployment / "experiments/client.py")])], []),
                ([], [str(target / "mounted")]),
                ([], [str(deployment)]),
            ):
                with self.assertRaises(RuntimeError):
                    check_inactive(target, refs, mounts)
            with mock.patch("deployment_cleanup.process_references",
                            return_value=[("100", [str(deployment)])]), \
                 mock.patch("deployment_cleanup.mount_paths", return_value=[]):
                with self.assertRaises(RuntimeError):
                    reclaim(root, apply=True)
            self.assertTrue((target / "binary").exists())
            external = root / "external"
            target.rename(external)
            target.symlink_to(external, target_is_directory=True)
            with self.assertRaises(ValueError):
                targets(root)
            with self.assertRaises(ValueError):
                targets(root, "../unsafe")
            self.assertTrue((external / "binary").exists())

    def test_restricted_proc_links_preserve_visible_command_and_other_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            proc = root / "987654321"
            proc.mkdir()
            (proc / "cmdline").write_bytes(b"cargo\0build\0")
            (proc / "fd").mkdir()
            def readlink(path):
                if path.name == "cwd":
                    raise PermissionError("ptrace denied")
                if path.name == "exe":
                    return "/tmp/" + NAME + "/target/release/rabia-server"
                raise FileNotFoundError(path)
            restricted = []
            with mock.patch("deployment_cleanup.os.readlink", side_effect=readlink):
                refs = process_references(restricted, proc_root=root)
            self.assertEqual(restricted, [{"pid": proc.name, "fields": ["cwd"]}])
            self.assertEqual(refs[0][1][0], "cargo build ")
            with self.assertRaisesRegex(RuntimeError, "live process"):
                check_inactive(Path("/tmp") / NAME / "target", refs, [])
            with self.assertRaisesRegex(RuntimeError, "restricted process links"):
                require_visible_commands(restricted, False)
            require_visible_commands(restricted, True)
            with self.assertRaisesRegex(RuntimeError, "cannot inspect"):
                require_visible_commands([{"pid": proc.name, "fields": ["cmdline"]}], True)

    def test_restricted_preview_is_read_only_and_apply_requires_acknowledgement(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            deployment = self.make_deployment(root)
            def scan(restricted):
                restricted.append({"pid": "123", "fields": ["cwd", "fd"]})
                return [("123", ["unrelated"])]
            with mock.patch("deployment_cleanup.process_references", side_effect=scan), \
                 mock.patch("deployment_cleanup.mount_paths", return_value=[]):
                preview = reclaim(root)
                self.assertTrue(preview["restricted_processes"])
                self.assertFalse(preview["removed"])
                with self.assertRaisesRegex(RuntimeError, "restricted process links"):
                    reclaim(root, apply=True)
                self.assertTrue((deployment / "target").is_dir())
                removed = reclaim(root, apply=True, allow_restricted=True)
                self.assertTrue(removed["restricted_processes"])
                self.assertFalse((deployment / "target").exists())

    def test_archive_and_manifest_barrier(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "run"
            output.mkdir()
            (output / "source.json").write_text(json.dumps(
                {"commit": SHA, "remote_dir": "/tmp/" + NAME}))
            trial = output / "trial"
            trial.mkdir()
            manifest = dict(valid=True, execution_complete=True, errors=[],
                            collection_errors=[], cleanup_errors=[])
            path = trial / "manifest.json"
            path.write_text(json.dumps(manifest))
            nodes = [mock.Mock(id=0), mock.Mock(id=1)]
            remote = mock.Mock()
            with mock.patch("deployment_cleanup.call_worker", return_value={}) as call:
                with self.assertRaisesRegex(ValueError, "no published archive"):
                    cleanup_collected(remote, nodes, output, SHA, 1)
                call.assert_not_called()
                output.with_name("run.tar.gz").write_bytes(b"published")
                for field in ("errors", "collection_errors", "cleanup_errors"):
                    path.write_text(json.dumps(dict(manifest, **{field: ["failure"]})))
                    with self.assertRaises(ValueError):
                        cleanup_collected(remote, nodes, output, SHA, 1)
                path.write_text(json.dumps(manifest))
                with self.assertRaises(ValueError):
                    cleanup_collected(remote, nodes, output, SHA, 2)
                call.assert_not_called()
                cleanup_collected(remote, nodes, output, SHA, 1)
                self.assertEqual([x.args[2] for x in call.call_args_list],
                                 ["preview", "preview", "remove", "remove"])
                receipt = json.loads(output.with_name("run.cleanup.json").read_text())
                self.assertTrue(receipt["complete"])
                self.assertEqual(path.read_text(), json.dumps(manifest))
                self.assertEqual(output.with_name("run.tar.gz").read_bytes(), b"published")
                call.reset_mock()
                call.side_effect = [{}, RuntimeError("active")]
                with self.assertRaises(RuntimeError):
                    cleanup_collected(remote, nodes, output, SHA, 1)
                self.assertEqual([x.args[2] for x in call.call_args_list], ["preview", "preview"])
                self.assertFalse(json.loads(output.with_name("run.cleanup.json").read_text())["complete"])

    def test_disk_preflight_fails_before_deploy(self):
        with mock.patch("deployment_cleanup.shutil.disk_usage",
                        return_value=mock.Mock(free=MIN_FREE)), \
             mock.patch("deployment_cleanup.call_worker",
                        return_value={"free_bytes": MIN_FREE - 1}):
            with self.assertRaisesRegex(RuntimeError, "node 0"):
                require_space(mock.Mock(), [mock.Mock(id=0)], Path("/tmp"))


if __name__ == "__main__":
    unittest.main()
