#!/usr/bin/env python3
"""Reclaim only generated Cargo targets on quiescent CloudLab deployments.

Never removes source, runs, logs or archives. Not a concurrent-deployment
lock: the operator must exclusively control these hosts while reclaiming.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import stat

GENERATED = re.compile(r"rabia-[0-9a-f]{12}-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}")
MIN_FREE = 2 * 1024**3


def owned_directory(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
        raise ValueError(f"not an owned real directory: {path}")
    return info


def targets(root, name=None):
    if name is not None and not GENERATED.fullmatch(name):
        raise ValueError("refusing non-generated deployment name")
    paths = [root / name] if name else sorted(root.glob("rabia-*"))
    found = []
    for path in paths:
        if not GENERATED.fullmatch(path.name):
            continue
        target = path / "target"
        if not os.path.lexists(target):
            continue
        parent = owned_directory(path)
        child = owned_directory(target)
        if parent.st_dev != root.stat().st_dev or child.st_dev != parent.st_dev:
            raise ValueError(f"unexpected filesystem: {target}")
        if not (path / "Cargo.toml").is_file() or not (path / "runs").is_dir():
            raise ValueError(f"missing deployment markers: {path}")
        found.append(target)
    return found


def process_references(restricted=None, proc_root=Path("/proc")):
    """Inspect visible same-user processes; report restricted fields separately.

    Linux ptrace/dumpability rules can deny readlink even for the same UID.
    Preserve every readable field, rather than discarding the entire PID.
    """
    if restricted is None:
        restricted = []
    ancestors = {os.getpid()}
    pid = os.getppid()
    while pid > 1 and pid not in ancestors:
        ancestors.add(pid)
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            pid = int(re.search(r"^PPid:\s+(\d+)", status, re.M).group(1))
        except FileNotFoundError:
            break
    refs = []
    for proc in proc_root.iterdir():
        if not proc.name.isdecimal() or int(proc.name) in ancestors:
            continue
        denied = set()
        fields = []
        try:
            try:
                if proc.stat().st_uid != os.getuid():
                    continue
            except PermissionError:
                denied.add("ownership")
                continue
            try:
                fields.append((proc / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace"))
            except PermissionError:
                denied.add("cmdline")
            for link in ("cwd", "exe"):
                try:
                    fields.append(os.readlink(proc / link))
                except FileNotFoundError:
                    pass
                except PermissionError:
                    denied.add(link)
            try:
                for fd in (proc / "fd").iterdir():
                    try:
                        fields.append(os.readlink(fd))
                    except FileNotFoundError:
                        pass
                    except PermissionError:
                        denied.add("fd")
            except FileNotFoundError:
                pass
            except PermissionError:
                denied.add("fd")
            refs.append((proc.name, fields))
        except (FileNotFoundError, ProcessLookupError):
            continue
        finally:
            if denied:
                restricted.append({"pid": proc.name, "fields": sorted(denied)})
    return refs


def require_visible_commands(restricted, allow_restricted):
    # Never waive inaccessible command lines or unknown process ownership.
    # Other restricted links require an explicit manual acknowledgement, or
    # the controller's successful exact-deployment collection barrier.
    if any(set(p["fields"]) & {"cmdline", "ownership"} for p in restricted):
        raise RuntimeError(f"cannot inspect process command/ownership: {restricted}")
    if restricted and not allow_restricted:
        raise RuntimeError(f"restricted process links: {restricted}; review preview before --allow-restricted-proc")


def mount_paths():
    # Linux mountinfo escapes whitespace/backslashes with octal sequences.
    return [re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), line.split()[4])
            for line in Path("/proc/self/mountinfo").read_text().splitlines()]


def check_inactive(target, refs, mounts):
    deployment = str(target.parent)
    for pid, fields in refs:
        if any(deployment in field for field in fields):
            raise RuntimeError(f"deployment referenced by live process {pid}: {deployment}")
    if any(m == deployment or m == str(target) or m.startswith(str(target) + "/")
           for m in mounts):
        raise RuntimeError(f"mount at or below target: {target}")


def reclaim(root, name=None, apply=False, allow_restricted=False):
    selected = targets(root, name)
    restricted = []
    refs, mounts = process_references(restricted), mount_paths()
    for target in selected:
        check_inactive(target, refs, mounts)
    before = shutil.disk_usage(root).free
    removed = []
    if apply and selected:
        require_visible_commands(restricted, allow_restricted)
        if not shutil.rmtree.avoids_symlink_attacks:
            raise RuntimeError("safe fd-based rmtree unavailable")
        for target in selected:
            # Revalidate identity, ownership and visible activity immediately
            # before removal. Exclusive hosts remain an operator prerequisite.
            if target not in targets(root, target.parent.name):
                raise RuntimeError(f"target changed: {target}")
            current_restricted = []
            check_inactive(target, process_references(current_restricted), mount_paths())
            require_visible_commands(current_restricted, allow_restricted)
            for item in current_restricted:
                if item not in restricted:
                    restricted.append(item)
            shutil.rmtree(target)
            removed.append(str(target))
    return dict(candidates=[str(t) for t in selected], removed=removed,
                free_before=before, free_after=shutil.disk_usage(root).free,
                restricted_processes=restricted)


def worker(action, name, allow_restricted=False):
    root = Path("/tmp")
    if action == "space":
        return {"free_bytes": shutil.disk_usage(root).free}
    if os.getuid() == 0:
        raise RuntimeError("refusing root cleanup")
    return reclaim(root, name, action == "remove", allow_restricted)


def call_worker(remote, node, action, name=None, allow_restricted=False):
    source = Path(__file__).read_text()
    argv = ["python3", "-c", source, "--worker", action]
    if name is not None:
        argv += ["--name", name]
    if allow_restricted:
        argv += ["--allow-restricted-proc"]
    return json.loads(remote.command(node, shlex.join(argv), timeout=900))


def require_space(remote, nodes, local_output):
    if shutil.disk_usage(local_output).free < MIN_FREE:
        raise RuntimeError(f"less than 2 GiB free at controller output {local_output}")
    for node in nodes:
        free = call_worker(remote, node, "space")["free_bytes"]
        if free < MIN_FREE:
            raise RuntimeError(f"node {node.id}: {free} bytes free in /tmp; reclaim build targets first")


def cleanup_collected(remote, nodes, output, expected_commit, expected_trials):
    """Only an already published, complete successful sweep permits automatic removal."""
    output = Path(output)
    archive = output.with_name(output.name + ".tar.gz")
    if not archive.is_file() or archive.stat().st_size == 0:
        raise ValueError(f"no published archive: {archive}")
    source = json.loads((output / "source.json").read_text())
    if source["commit"] != expected_commit:
        raise ValueError("cleanup source mismatch")
    manifests = sorted(output.glob("*/manifest.json"))
    if len(manifests) != expected_trials or not manifests:
        raise ValueError("cleanup requires all expected manifests")
    for path in manifests:
        m = json.loads(path.read_text())
        if (not m["valid"] or not m["execution_complete"] or
                any(m[k] for k in ("errors", "collection_errors", "cleanup_errors"))):
            raise ValueError(f"cleanup refuses incomplete evidence: {path}")
    remote_dir = Path(source["remote_dir"])
    if remote_dir.parent != Path("/tmp") or not GENERATED.fullmatch(remote_dir.name):
        print("Preserving custom deployment directory:", remote_dir, flush=True)
        return
    if not remote_dir.name.startswith("rabia-" + expected_commit[:12] + "-"):
        raise ValueError("cleanup deployment commit prefix mismatch")
    # Preview every participant before deleting anything. The receipt lives
    # outside the immutable evidence archive and is updated per participant.
    nodes = tuple(nodes)
    receipt = output.with_name(output.name + ".cleanup.json")
    records = {"deployment": str(remote_dir), "archive": str(archive),
               "preview": {}, "removed": {}, "complete": False}
    def save():
        receipt.write_text(json.dumps(records, indent=2) + "\n")
    try:
        for node in nodes:
            records["preview"][str(node.id)] = call_worker(remote, node, "preview", remote_dir.name)
        save()
        for result in records["preview"].values():
            if result.get("candidates"):
                require_visible_commands(result.get("restricted_processes", []), True)
        for node in nodes:
            # Exact successful archive and process-stop barrier, not general
            # permission to remove other deployments. Retain partial visibility
            # evidence in the receipt; command/ownership denials still fail.
            records["removed"][str(node.id)] = call_worker(
                remote, node, "remove", remote_dir.name, allow_restricted=True)
            save()
        records["complete"] = True
    finally:
        save()
    print("BUILD CLEANUP", receipt, flush=True)


def controller_for(topology):
    from cluster import Remote, Topology
    topo = Topology.from_doc(topology)
    return Remote(topo.ssh_user, local_node_id=topo.controller_node_id), topo.active()


def cleanup_pinned(output, sha, count):
    """Old pinned runners are not patched; controller cleans after publication."""
    source = json.loads((Path(output) / "source.json").read_text())
    docs = json.loads((Path(output) / "topology.json").read_text())
    if len(docs) != 1:
        raise ValueError("expected one pinned topology")
    remote, nodes = controller_for(dict(docs[0], ssh_user=source["ssh_user"]))
    cleanup_collected(remote, nodes, output, sha, count)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--topology", type=Path, default=Path("experiments/topologies/apt5_three.json"))
    p.add_argument("--apply", action="store_true", help="remove targets; only on exclusively quiescent hosts")
    p.add_argument("--allow-restricted-proc", action="store_true",
                   help="after preview and confirming idle hosts, allow denied cwd/exe/fd links (not command or ownership)")
    p.add_argument("--worker", choices=("space", "preview", "remove"), help=argparse.SUPPRESS)
    p.add_argument("--name", help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.worker:
        print(json.dumps(worker(args.worker, args.name, args.allow_restricted_proc)))
        return
    from cluster import Remote, Topology
    topo = Topology.load(args.topology)
    remote = Remote(topo.ssh_user, local_node_id=topo.controller_node_id)
    nodes = topo.active()
    # Manual recovery includes abandoned/incomplete builds; raw runs and
    # source remain intact. The explicit apply authorizes rebuildable targets.
    previews = []
    for node in nodes:
        result = call_worker(remote, node, "preview")
        previews.append(result)
        print(node.ssh_host, json.dumps(result), flush=True)
    if args.apply:
        for result in previews:
            if result["candidates"]:
                require_visible_commands(result["restricted_processes"], args.allow_restricted_proc)
        for node in nodes:
            result = call_worker(remote, node, "remove", allow_restricted=args.allow_restricted_proc)
            print(node.ssh_host, json.dumps(result), flush=True)
    else:
        print("Preview only. Stop all experiment controllers before --apply.", flush=True)


if __name__ == "__main__":
    main()
