"""Adapted from ltseng3/lock experiments/cluster.py (997e477e). Controller-local execution, SSH elsewhere."""
from __future__ import annotations

import dataclasses
import ipaddress
import json
import os
import pathlib
import shlex
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor

@dataclasses.dataclass(frozen=True)
class Node:
    id: int
    ssh_host: str
    tcp_ip: str
    role: str

@dataclasses.dataclass(frozen=True)
class Topology:
    nodes: tuple[Node, ...]
    replicas: tuple[int, ...]
    clients: tuple[int, ...]
    peer_port: int
    client_port: int
    controller_node_id: int
    ssh_user: str

    @classmethod
    def load(cls, path: pathlib.Path) -> "Topology":
        return cls.from_doc(json.loads(path.read_text()))

    @classmethod
    def from_doc(cls, doc: dict) -> "Topology":
        nodes = tuple(Node(**entry) for entry in doc["nodes"])
        ids = [node.id for node in nodes]
        if not nodes or len(ids) != len(set(ids)) or min(ids) < 0 or max(ids) > 255:
            raise ValueError("node IDs must be distinct and in 0..255")
        if len({n.ssh_host for n in nodes}) != len(nodes):
            raise ValueError("SSH hosts must be distinct")
        fixed_ips = [n.tcp_ip for n in nodes if n.tcp_ip != "auto"]
        if len(set(fixed_ips)) != len(fixed_ips):
            raise ValueError("TCP IPs must be distinct")
        for n in nodes:
            if n.tcp_ip != "auto" and ipaddress.ip_address(n.tcp_ip).version != 4:
                raise ValueError('IPv4 experiment addresses required')
            if n.role not in ("replica", "client", "controller", "both"):
                raise ValueError(f"bad role: {n.role}")
        replicas = tuple(doc["replicas"])
        clients = tuple(doc["clients"])
        if len(replicas) not in (3, 5) or len(replicas) % 2 == 0:
            raise ValueError("exactly 3 or 5 replicas required")
        if (len(set(replicas)) != len(replicas) or len(set(clients)) != len(clients)
                or set(replicas + clients) != {n.id for n in nodes if n.role != 'controller'}):
            raise ValueError("replicas/clients must cover active nodes without duplicate IDs")
        by_id = {n.id: n for n in nodes}
        for x in replicas:
            if by_id[x].role not in ("replica", "both"):
                raise ValueError("replica role mismatch")
        for x in clients:
            if by_id[x].role not in ("client", "both"):
                raise ValueError("client role mismatch")
        for n in nodes:
            expected = ("both" if n.id in replicas and n.id in clients else
                        "replica" if n.id in replicas else "client" if n.id in clients else "controller")
            if n.role != expected:
                raise ValueError("node role does not match membership")
        if len(clients) == 0:
            raise ValueError("at least one client required")
        controller_node_id = int(doc["controller_node_id"])
        if controller_node_id not in by_id:
            raise ValueError("controller_node_id must identify a configured node")
        ssh_user = str(doc.get("ssh_user", "tsengle")).strip()
        if not ssh_user:
            raise ValueError("ssh_user cannot be empty")
        peer_port = int(doc.get("peer_port", 7000))
        client_port = int(doc.get("client_port", 8000))
        if not (1 <= peer_port <= 65535 and 1 <= client_port <= 65535 and peer_port != client_port):
            raise ValueError("distinct valid peer/client ports required")
        return cls(nodes, replicas, clients, peer_port, client_port, controller_node_id, ssh_user)

    def active(self):
        return tuple(self.by_id(i) for i in dict.fromkeys(self.replicas + self.clients))

    def config(self, cluster_id: int, seed: int) -> str:
        if any(self.by_id(i).tcp_ip == "auto" for i in self.replicas):
            raise ValueError("resolve IPoIB addresses before writing cluster config")
        return f"{cluster_id}\n{seed}\n" + "".join(
            f"{self.by_id(i).tcp_ip}:{self.peer_port} {self.by_id(i).tcp_ip}:{self.client_port}\n"
            for i in self.replicas)

    def server_ids(self) -> str:
        return ",".join(map(str, self.replicas))

    def client_ids(self) -> str:
        return ",".join(map(str, self.clients))

    def by_id(self, node_id: int) -> Node:
        return next(node for node in self.nodes if node.id == node_id)

class Remote:
    def __init__(self, ssh_user: str, identity: str | None = None,
                 dry_run: bool = False, local_node_id: int | None = None):
        if not ssh_user or ssh_user.startswith('-') or any(c.isspace() for c in ssh_user):
            raise ValueError('invalid SSH user')
        self.user = ssh_user
        self.identity = os.path.expanduser(identity) if identity else None
        self.dry_run = dry_run
        self.local_node_id = local_node_id

    def _is_local(self, node: Node) -> bool:
        return node.id == self.local_node_id

    def _ssh_options(self) -> list[str]:
        result = ["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
                  "-o", "ConnectTimeout=10"]
        if self.identity:
            result += ["-i", self.identity]
        return result

    def _target(self, node: Node) -> str:
        if not node.ssh_host or node.ssh_host.startswith('-') or any(c.isspace() for c in node.ssh_host):
            raise ValueError('invalid SSH host')
        return f"{self.user}@{node.ssh_host}"

    def command(self, node: Node, script: str, check: bool = True, timeout: float = 30) -> str:
        if self._is_local(node):
            cmd = ["bash", "-lc", script]
            location = f"local node {node.id}"
        else:
            cmd = ["ssh", *self._ssh_options(), self._target(node),
                   "bash", "-lc", shlex.quote(script)]
            location = f"ssh node {node.id}"
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return ""
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if check and proc.returncode:
            raise RuntimeError(f"{location}: {proc.stderr.strip()} {proc.stdout.strip()}")
        return proc.stdout

    def clock_bounds(self,node: Node):
        # Same wall clock on the local controller. No subprocess needed.
        if self._is_local(node):
            return (0,0)
        from clock_sync import PROBE, probe_bounds
        argv=["ssh","-T",*self._ssh_options(),self._target(node),
              shlex.join(["python3","-u","-c",PROBE])]
        return probe_bounds(argv)

    def deploy(self, node: Node, source: pathlib.Path, remote_dir: str) -> None:
        self.command(node, f"mkdir -p {shlex.quote(remote_dir)}")
        cmd = ["rsync", "-az", "--exclude=.git", "--exclude=target",
               "--exclude=results", "--exclude=__pycache__"]
        if self._is_local(node):
            cmd += [f"{source}/", f"{remote_dir}/"]
        else:
            cmd += ["-e", shlex.join(["ssh", *self._ssh_options()]),
                    f"{source}/", f"{self._target(node)}:{remote_dir}/"]
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return
        subprocess.run(cmd, check=True, timeout=300)

    def collect(self, node: Node, remote_file: str, destination: pathlib.Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if self._is_local(node):
            if self.dry_run:
                print("DRY RUN:", shlex.join(["cp", remote_file, str(destination)]))
                return
            shutil.copy2(remote_file, destination)
            return
        cmd = ["scp", "-q", *self._ssh_options(), f"{self._target(node)}:{remote_file}",
               str(destination)]
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return
        subprocess.run(cmd, check=True, timeout=120)

    def collect_tree(self, node: Node, remote_dir: str, destination: pathlib.Path) -> None:
        """One bulk transfer per host, after the experiment sweep."""
        destination.mkdir(parents=True, exist_ok=True)
        if self._is_local(node):
            shutil.copytree(remote_dir, destination, dirs_exist_ok=True)
            return
        cmd = ["rsync", "-az", "-e", shlex.join(["ssh", *self._ssh_options()]),
               f"{self._target(node)}:{remote_dir}/", f"{destination}/"]
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return
        subprocess.run(cmd, check=True, timeout=300)

    def parallel(self, nodes: tuple[Node, ...], fn) -> None:
        with ThreadPoolExecutor(max_workers=max(1, len(nodes))) as pool:
            futures = {pool.submit(fn, n): n for n in nodes}
            for future, node in futures.items():
                try:
                    future.result()
                except Exception as exc:
                    raise RuntimeError(f"node {node.id}: {exc}") from exc

def discover_ipoib(interfaces):
    """Require exactly one usable address on an InfiniBand link in 10.10.1/24."""
    network = ipaddress.ip_network("10.10.1.0/24")
    found = set()
    for dev in interfaces:
        if dev.get("link_type") != "infiniband" or "UP" not in dev.get("flags", []):
            continue
        for a in dev.get("addr_info", []):
            if a.get("family") == "inet":
                ip = ipaddress.ip_address(a["local"])
                if ip in network and ip not in (network.network_address, network.broadcast_address):
                    found.add(str(ip))
    if len(found) != 1:
        raise ValueError(f"expected exactly one UP IPoIB 10.10.1.x address, found {sorted(found)}; configure network or explicit tcp_ip")
    return next(iter(found))
