"""Small current-state differential oracle using the official etcd JSON gateway.

Starts a disposable loopback-only server; never accepts a remote endpoint.
The caller must supply the SHA-256 of the binary from a verified release archive.
"""
import argparse
import base64
import hashlib
import json
import random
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
RANDOM_KEYS = (
    b"\0", b"\0\0", b"\0\xff", b"\x01", b"a", b"a\0", b"a\0\xff",
    b"a\x01", b"a\xfe\xff", b"a\xff", b"a\xff\0", b"b", b"b\0",
    b"\x80", b"\xfe", b"\xfe\xff", b"\xff", b"\xff\0", b"\xff\xff", b"\xff\xff\0",
)
RANDOM_PREFIXES = (b"\0", b"a", b"a\0", b"a\xfe\xff", b"a\xff", b"b", b"\xff", b"\xff\xff")
POLICY_FIXTURE = {"scan_entries": 3, "delete_entries": 2, "response_bytes": 52, "change_bytes": 62}
CANDIDATE_ERRORS = {
    "empty_key": "EmptyKey", "invalid_span": "InvalidSpan", "invalid_limit": "InvalidLimit",
    "counter_exhausted": "CounterExhausted", "scan_limit": "ScanLimit", "delete_limit": "DeleteLimit",
    "response_limit": "ResponseLimit", "change_limit": "ChangeLimit",
}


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


def prefix_span(prefix):
    # etcd represents an open upper bound with the one-byte zero sentinel.
    for index in range(len(prefix) - 1, -1, -1):
        if prefix[index] != 255:
            return Span(prefix, prefix[:index] + bytes((prefix[index] + 1,)))
    return Span(prefix, unbounded=True)


def random_history(seed, steps):
    """Generate a small-keyspace trace with deliberate binary boundary cases."""
    rng = random.Random(seed)
    for _ in range(steps):
        key = rng.choice(RANDOM_KEYS)
        choice = rng.randrange(10)
        if choice < 5:
            value = rng.randbytes(rng.choice((0, 0, 1, 2, 5, 12)))
            yield Put(key, value, bool(rng.getrandbits(1)))
            continue
        span = rng.choice((
            Span(key),
            Span(key, rng.choice(RANDOM_KEYS[1:])),
            Span(key, unbounded=True),
            prefix_span(rng.choice(RANDOM_PREFIXES)),
        ))
        if choice < 9:
            yield Range(span, rng.choice((0, 0, 1, 2, 5)), bool(rng.getrandbits(1)), bool(rng.getrandbits(1)))
        else:
            yield DeleteRange(span, bool(rng.getrandbits(1)))


def http(endpoint, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = HttpRequest(endpoint + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def candidate_line(operation):
    def flag(value):
        return str(value).lower()

    if isinstance(operation, Put):
        fields = ("put", operation.key.hex(), operation.value.hex(), flag(operation.prev_kv))
    else:
        span = operation.span
        end = "from" if span.unbounded else "exact" if span.end is None else span.end.hex()
        key = span.start.hex()
        if isinstance(operation, Range):
            fields = ("range", key, end, str(operation.limit), flag(operation.keys_only), flag(operation.count_only))
        else:
            fields = ("delete", key, end, flag(operation.prev_kv))
    return "\t".join(fields)


def candidate_expected(operation, response, changes):
    def records(entries):
        return ";".join(f"{e.key.hex()},{e.value.hex()},{e.create_revision},{e.mod_revision},{e.version}" for e in entries)

    fields = [str(response.revision)]
    if response.error is not None:
        return "\t".join(fields + ["error", CANDIDATE_ERRORS[response.error]])
    if isinstance(operation, Put):
        fields += ["put", records(response.previous)]
    elif isinstance(operation, Range):
        fields += ["range", str(response.count), str(response.more).lower(), records(response.kvs)]
    else:
        fields += ["delete", str(response.deleted), records(response.previous)]
    fields.append("|".join("/".join((str(c.revision), str(c.ordinal), records((c.before,) if c.before else ()),
                                     records((c.after,) if c.after else ()))) for c in changes))
    return "\t".join(fields)


def compare_candidate(candidate, trace, evidence, arguments=()):
    command = [str(candidate.resolve(strict=True)), *arguments]
    lines = [candidate_line(operation) for _, operation, _, _ in trace]
    details = {"command": command, "input": lines, "matched": 0}
    evidence["candidate"] = details
    try:
        run = subprocess.run(command, input="\n".join(lines) + "\n", capture_output=True, text=True, timeout=15)
    except subprocess.TimeoutExpired as error:
        details.update(timeout=error.timeout, stdout=(error.stdout or b"").decode(errors="replace"),
                       stderr=(error.stderr or b"").decode(errors="replace"))
        raise
    details.update(stdout=run.stdout, stderr=run.stderr, exit=run.returncode)
    run.check_returncode()
    replies = run.stdout.splitlines()
    if len(replies) != len(trace):
        raise AssertionError(f"Rust candidate returned {len(replies)} lines for {len(trace)} requests")
    for index, ((case, operation, response, changes), actual) in enumerate(zip(trace, replies, strict=True), 1):
        expected = candidate_expected(operation, response, changes)
        case.update(candidate=actual, candidate_expected=expected, candidate_matches=actual == expected)
        if actual != expected:
            raise AssertionError(f"Rust candidate mismatch at case {index}: {case}")
        details["matched"] = index


def compare(endpoint, evidence, candidate=None, *, random_steps=0, seed=0, candidate_arguments=()):
    state = State()
    trace = []
    if random_steps:
        evidence["random"] = {"generator": "binary-key-corpus-v1", "seed": seed, "steps": random_steps}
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
    if candidate is not None:
        operations += (
            Range(Span(b"a", b"b"), 1, count_only=True),
            Range(Span(b"a", b"a")), Range(Span(b"b", b"a")),
            Put(b"\xff\x00", b"descendant"), Range(Span(b"\xff", unbounded=True)),
            Range(Span(b"\xff")),
        )
    def successful_case(operation, **label):
        nonlocal state
        method, body = encode(operation)
        state, expected, changes = execute(state, Request(operation))
        status, raw = http(endpoint, "/v3/kv/" + method, body)
        case = {"rpc": method, "request": body, "status": status, "response": raw, "expected_model": repr(expected), **label}
        evidence["cases"].append(case)
        trace.append((case, operation, expected, changes))
        case["matches"] = status == 200 and normalize(operation, raw) == expected
        if not case["matches"]:
            raise AssertionError(f"differential mismatch in case {len(evidence['cases'])}: {case}")

    for operation in operations:
        successful_case(operation)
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
        if method == "put":
            operation = Put(b"", b"empty-key")
            _, expected, changes = execute(state, Request(operation))
            trace.append((case, operation, expected, changes))
    # Invalid transactions must not publish partial state.
    successful_case(Range(Span(b"a")))
    if random_steps:
        for step, operation in enumerate(random_history(seed, random_steps), 1):
            successful_case(operation, phase="random", random_step=step)
        successful_case(Range(Span(b"\0", unbounded=True)), phase="final_snapshot")
    if candidate is not None:
        compare_candidate(candidate, trace, evidence, candidate_arguments)


def compare_policy(candidate, evidence, candidate_arguments=()):
    """Check candidate-specific caps against hand-labeled rejection cases."""
    all_keys = Span(b"\0", unbounded=True)
    abc = Span(b"a", b"d")
    ef = Span(b"e", b"g")
    gh = Span(b"g", b"i")
    cases = [(Put(key, b"v"), None) for key in (b"a", b"b", b"c", b"d")]
    cases += [
        (Range(all_keys, count_only=True), "scan_limit"),
        (Range(abc, limit=2), None),
        (Range(abc), "response_limit"),
        (DeleteRange(abc, prev_kv=True), "delete_limit"),
        (Range(abc, count_only=True), None),
        (Put(b"e", b"1" * 8), None),
        (Put(b"f", b"2" * 8), None),
        (DeleteRange(ef), "change_limit"),
        (Range(ef, keys_only=True), None),
        (Put(b"g", b"g" * 5), None),
        (Put(b"h", b"h" * 5), None),
        (DeleteRange(gh, prev_kv=True), "response_limit"),
        (DeleteRange(gh), None),
        (Range(gh), None),
        (Put(b"z", b"z" * 29), None),
        (Put(b"z", b"", prev_kv=True), "response_limit"),
        (Put(b"z", b""), "change_limit"),
        (Range(Span(b"z"), keys_only=True), None),
        (Put(b"a", b"a" * 11, prev_kv=True), None),
        (Range(Span(b"a")), None),
    ]
    policy = {"limits": POLICY_FIXTURE, "cases": []}
    evidence["policy"] = policy
    state = State()
    trace = []
    for operation, error in cases:
        if error is None:
            state, expected, changes = execute(state, Request(operation))
        else:
            expected, changes = Response(state.revision, error=error), ()
        case = {"operation": candidate_line(operation), "expected_model": repr(expected)}
        policy["cases"].append(case)
        trace.append((case, operation, expected, changes))
    limits = [str(POLICY_FIXTURE[field]) for field in ("scan_entries", "delete_entries", "response_bytes", "change_bytes")]
    compare_candidate(candidate, trace, policy, (*candidate_arguments, "--limits", *limits))


def ports():
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--candidate", type=Path, help="optional compiled examples/v16b_oracle executable")
    parser.add_argument("--random-steps", type=int, default=0, help="append this many seeded current-state operations")
    parser.add_argument("--seed", type=int, default=0, help="seed for the opt-in randomized history")
    parser.add_argument("--policy-cases", action="store_true", help="also test small candidate-only application budgets")
    parser.add_argument("--candidate-wire", action="store_true", help="round trip normalized Rust candidate operations through V16 command bytes")
    parser.add_argument("--out", type=Path, required=True, help="new evidence directory")
    args = parser.parse_args()
    if args.random_steps < 0:
        parser.error("--random-steps must be nonnegative")
    if args.candidate is None and (args.policy_cases or args.candidate_wire):
        parser.error("--policy-cases and --candidate-wire require --candidate")
    candidate_arguments = ("--wire",) if args.candidate_wire else ()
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
                    compare(endpoint, evidence, args.candidate, random_steps=args.random_steps,
                            seed=args.seed, candidate_arguments=candidate_arguments)
                    if args.policy_cases:
                        compare_policy(args.candidate, evidence, candidate_arguments)
                    evidence["result"] = "pass"
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
    except Exception as error:
        evidence["failure"] = {"kind": type(error).__name__, "message": str(error)}
        raise
    finally:
        (args.out / "oracle.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(f"{len(evidence['cases'])} cases matched; evidence: {args.out}")
    if args.candidate is not None:
        print(f"{evidence['candidate']['matched']} Rust candidate cases matched")
    if args.policy_cases:
        print(f"{evidence['policy']['candidate']['matched']} Rust resource-policy cases matched")


if __name__ == "__main__":
    main()
