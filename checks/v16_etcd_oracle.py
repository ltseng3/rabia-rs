"""Small current-state differential oracle using the official etcd JSON gateway.

Starts a disposable loopback-only server; never accepts a remote endpoint.
The caller must supply the SHA-256 of the binary from a verified release archive.
"""
import argparse
import base64
import hashlib
import json
import socket
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request as HttpRequest, build_opener

from v16_application_model import DeleteRange, Entry, Put, Range, Request, Response, Span, State, execute

VERSION = "3.6.15"
PROTO_BLOB = "983dc01725f43f3ceedab25ae1ff63802ce58ae6"
OPENER = build_opener(ProxyHandler({}))


def b64(value):
    return base64.b64encode(value).decode("ascii")


def span_fields(span):
    result = {"key": b64(span.start)}
    if span.unbounded:
        result["range_end"] = b64(b"\x00")
    elif span.end is not None:
        if span.end in (b"", b"\x00"):
            raise ValueError("literal endpoint is reserved by etcd")
        result["range_end"] = b64(span.end)
    return result


def encode(operation):
    if isinstance(operation, Put):
        return "put", {"key": b64(operation.key), "value": b64(operation.value), "prev_kv": operation.prev_kv}
    if isinstance(operation, Range):
        return "range", {**span_fields(operation.span), "limit": str(operation.limit), "keys_only": operation.keys_only, "count_only": operation.count_only}
    if isinstance(operation, DeleteRange):
        return "deleterange", {**span_fields(operation.span), "prev_kv": operation.prev_kv}
    raise TypeError("unsupported oracle operation")


def entry(raw):
    return Entry(base64.b64decode(raw["key"], validate=True), base64.b64decode(raw.get("value", ""), validate=True), int(raw["create_revision"]), int(raw["mod_revision"]), int(raw["version"]))


def normalize(operation, raw):
    revision = int(raw["header"]["revision"])
    if isinstance(operation, Put):
        return Response(revision, previous=(entry(raw["prev_kv"]),) if "prev_kv" in raw else ())
    if isinstance(operation, Range):
        return Response(revision, kvs=tuple(map(entry, raw.get("kvs", ()))), count=int(raw.get("count", 0)), more=raw.get("more", False))
    if isinstance(operation, DeleteRange):
        return Response(revision, previous=tuple(map(entry, raw.get("prev_kvs", ()))), deleted=int(raw.get("deleted", 0)))
    raise TypeError("unsupported oracle operation")


def http(endpoint, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = HttpRequest(endpoint + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def compare(endpoint, evidence):
    state = State()
    operations = (
        Range(Span(b"a")), Put(b"a", b""), Range(Span(b"a")),
        Put(b"a", b"", True), Put(b"a\x00", b"nul"),
        Put(b"a\xff", b"high"), Put(b"b", b"outside"), Put(b"\xff", b"last"),
        Range(Span(b"a", b"b")), Range(Span(b"a", b"b"), 2),
        Range(Span(b"a", b"b"), count_only=True),
        Range(Span(b"a", b"b"), keys_only=True),
        Range(Span(b"\xff", unbounded=True)),
        Range(Span(b"\x00", unbounded=True)),
        DeleteRange(Span(b"missing")), DeleteRange(Span(b"a", b"b"), True),
        Range(Span(b"a")), Put(b"a", b"recreated"), Range(Span(b"a")),
    )
    for operation in operations:
        method, body = encode(operation)
        state, expected, _ = execute(state, Request(operation))
        status, raw = http(endpoint, "/v3/kv/" + method, body)
        case = {"rpc": method, "request": body, "status": status, "response": raw, "expected_model": repr(expected)}
        evidence["cases"].append(case)
        case["matches"] = status == 200 and normalize(operation, raw) == expected
        if not case["matches"]:
            raise AssertionError(f"differential mismatch in case {len(evidence['cases'])}: {case}")
    # Both branches are validated, even when the invalid branch is not selected.
    key = b64(b"a")
    put = {"request_put": {"key": key, "value": b64(b"invalid")}}
    invalid = {"compare": [], "success": [], "failure": [put, put]}
    for method, body in (("put", {"value": b64(b"empty-key")}), ("txn", invalid)):
        status, raw = http(endpoint, "/v3/kv/" + method, body)
        case = {"rpc": method, "request": body, "status": status, "response": raw}
        evidence["cases"].append(case)
        case["matches"] = status == 400 and int(raw.get("code", -1)) == 3
        if not case["matches"]:
            raise AssertionError(f"validation mismatch: {case}")
    # Invalid transactions must not publish partial state.
    operation = Range(Span(b"a"))
    _, expected, _ = execute(state, Request(operation))
    method, body = encode(operation)
    status, raw = http(endpoint, "/v3/kv/" + method, body)
    evidence["cases"].append({"rpc": method, "request": body, "status": status, "response": raw, "expected_model": repr(expected)})
    evidence["cases"][-1]["matches"] = status == 200 and normalize(operation, raw) == expected
    if not evidence["cases"][-1]["matches"]:
        raise AssertionError("invalid operation changed state")


def ports():
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--out", type=Path, required=True, help="new evidence directory")
    args = parser.parse_args()
    binary = args.etcd.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    if digest != args.sha256.lower():
        raise SystemExit("etcd binary SHA-256 mismatch")
    version = subprocess.check_output([str(binary), "--version"], text=True, timeout=10)
    if f"etcd Version: {VERSION}" not in version.splitlines():
        raise SystemExit(f"wrong etcd version: {version}")
    args.out.mkdir(parents=True, exist_ok=False)
    evidence = {"source_tag": "v" + VERSION, "rpc_proto_git_blob": PROTO_BLOB, "executable_sha256": digest, "version_output": version, "cases": [], "result": "failed"}
    try:
        with tempfile.TemporaryDirectory(prefix="rabia-etcd-oracle-") as directory:
            client_port, peer_port = ports()
            endpoint = f"http://127.0.0.1:{client_port}"
            peer = f"http://127.0.0.1:{peer_port}"
            command = [str(binary), "--name", "oracle", "--data-dir", directory, "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer, "--initial-cluster", f"oracle={peer}", "--initial-cluster-state", "new"]
            evidence["command"] = command
            with (args.out / "server.log").open("wb") as log:
                process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic() + 30
                    while True:
                        if process.poll() is not None or time.monotonic() >= deadline:
                            raise RuntimeError("etcd startup failed; see server.log")
                        try:
                            status, health = http(endpoint, "/health")
                            if status == 200 and health.get("health") == "true":
                                break
                        except (URLError, TimeoutError, ValueError):
                            pass
                        time.sleep(0.1)
                    status, server = http(endpoint, "/version")
                    evidence["server_version"] = server
                    if status != 200 or server.get("etcdserver") != VERSION:
                        raise RuntimeError("running server version mismatch")
                    compare(endpoint, evidence)
                    evidence["result"] = "pass"
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
    finally:
        (args.out / "oracle.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(f"{len(evidence['cases'])} cases matched; evidence: {args.out}")


if __name__ == "__main__":
    main()
