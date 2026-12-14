"""Explicit, repeatable Ubuntu/Debian benchmark-host provisioning.

No root Rust installation, SSH key changes, network changes, or benchmark runs.
The controller must already have Python 3.11+, Git and working SSH.
"""
from __future__ import annotations
import concurrent.futures
import json
import pathlib
import shlex
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]
TOOLCHAIN = tomllib.loads((ROOT/"rust-toolchain.toml").read_text())["toolchain"]["channel"]
COMMON_PACKAGES = ("python3", "rsync", "coreutils", "util-linux", "iproute2")
BUILD_PACKAGES = ("build-essential", "curl", "ca-certificates")
CONTROLLER_PACKAGES = ("git", "openssh-client", "tar")

def package_script(packages):
    # Only missing packages require sudo or network access. No apt upgrade.
    return """set -eu
command -v dpkg-query >/dev/null || { echo 'Bootstrap requires Ubuntu/Debian' >&2; exit 1; }
missing=()
for pkg in """ + shlex.join(packages) + """; do
    if [ "$(dpkg-query -W -f='${Status}' "$pkg" 2>/dev/null || true)" != "install ok installed" ]; then
        missing+=("$pkg")
    fi
done
if (( ${#missing[@]} )); then
    sudo -n true || { echo 'Passwordless sudo required for missing packages; install them manually or enable sudo for this reservation' >&2; exit 1; }
    sudo -n env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=120 update
    sudo -n env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=120 install -y --no-install-recommends "${missing[@]}"
else
    echo 'System packages already installed'
fi
python3 -c 'import sys; assert sys.version_info >= (3, 11), "Python 3.11+ required"'
"""

def rust_script():
    return """set -eu
test "$(id -u)" -ne 0 || { echo 'Install Rust as the experiment user, not root' >&2; exit 1; }
export CARGO_HOME="$HOME/.cargo"
if [ ! -x "$CARGO_HOME/bin/rustup" ]; then
    installer=$(mktemp)
    trap 'rm -f "$installer"' EXIT
    curl --proto '=https' --tlsv1.2 --fail --silent --show-error --location --retry 3 https://sh.rustup.rs -o "$installer"
    sh "$installer" -y --profile minimal --default-toolchain none --no-modify-path
fi
version=""" + shlex.quote(TOOLCHAIN) + """
if ! "$CARGO_HOME/bin/rustup" toolchain list | awk '{print $1}' | grep -Eq "^$version(-|$)"; then
    "$CARGO_HOME/bin/rustup" toolchain install "$version" --profile minimal
fi
"$CARGO_HOME/bin/rustc" +"$version" --version
"$CARGO_HOME/bin/cargo" +"$version" --version
cc --version
"""

def bootstrap(remote, topologies, output):
    """Install union of required roles, report every host, then fail on errors."""
    nodes = {n.id:n for t in topologies for n in t.nodes}
    replicas = {i for t in topologies for i in t.replicas}
    controller = topologies[0].controller_node_id
    active = {n.id for t in topologies for n in t.active()} | {controller}
    report = {i:{"ssh_host":nodes[i].ssh_host,"replica":i in replicas,
                 "packages":"pending","rust":"pending" if i in replicas else "not needed"}
              for i in sorted(active)}
    def step(i, name, script):
        node=nodes[i]
        try:
            log=remote.command(node, script+" 2>&1", timeout=900)
            (output/f"setup-{i}-{name}.log").write_text(log)
            report[i][name]="OK"
            print(f"SETUP node {i} {node.ssh_host}: {name} OK",flush=True)
        except Exception as exc:
            report[i][name]="FAILED"
            report[i][name+"_error"]=str(exc)
            (output/f"setup-{i}-{name}.log").write_text(str(exc)+"\n")
            print(f"SETUP node {i} {node.ssh_host}: {name} FAILED: {exc}",flush=True)
    # Validate SSH, user and local-controller identity before privileged work.
    # Address checking is done by the runner before this function.
    def packages(i):
        required=list(COMMON_PACKAGES)
        if i in replicas:
            required.extend(BUILD_PACKAGES)
        if i==controller:
            required.extend(CONTROLLER_PACKAGES)
        step(i,"packages",package_script(tuple(dict.fromkeys(required))))
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(8,len(active))) as pool:
        list(pool.map(packages, sorted(active)))
    # Serialize rustup to avoid simultaneous writes if nodes share a home.
    for i in sorted(replicas):
        if report[i]["packages"]=="OK":
            step(i,"rust",rust_script())
        else:
            report[i]["rust"]="skipped"
    (output/"setup.json").write_text(json.dumps(report,indent=2)+"\n")
    failed=[i for i,r in report.items() if r["packages"]!="OK" or r["rust"] not in ("OK","not needed")]
    if failed:
        raise RuntimeError(f"bootstrap failed on nodes {failed}; see {output}/setup-*.log; rerun --setup after resolving prerequisites")
