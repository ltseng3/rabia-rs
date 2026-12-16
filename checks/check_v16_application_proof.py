#!/usr/bin/env python3
"""Verify the V16b application with exactly the reviewed byte-index trust sites."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess


ROOT = Path(__file__).resolve().parents[1]
ENTRY = "spec/v16_application_entry.rs"
INDEX = "src/v16_index.rs"
INDEX_SHA256 = "6bdb90261403fa90d2037db0feadc9d577fae9a66851bf2eeaebd1fb67b7acd4"
TRUSTED = Counter(("own_key", "get", "insert", "remove", "range", "view", "next"))
DIAGNOSTIC = "external_body/assume_specification not allowed with --no-cheating"


def run(command, output):
    output.with_suffix(".command").write_text(shlex.join(command) + "\n")
    with output.open("w") as stream:
        process = subprocess.run(command, cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT, timeout=180)
    output.with_suffix(".exit").write_text(f"{process.returncode}\n")
    return process.returncode


def audit(log):
    seen = Counter()
    for line in log.read_text().splitlines():
        diagnostic = json.loads(line)
        if diagnostic.get("level") != "error":
            continue
        message = diagnostic["message"]
        if not diagnostic["spans"] and re.fullmatch(r"aborting due to \d+ previous errors(?:; \d+ warnings emitted)?", message):
            continue
        spans = [span for span in diagnostic["spans"] if span["is_primary"]]
        if message != DIAGNOSTIC or len(spans) != 1:
            raise SystemExit(f"Unexpected verifier rejection: {message}")
        span = spans[0]
        name = re.search(r"\bfn\s+(\w+)", span["text"][0]["text"])
        if (ROOT / span["file_name"]).resolve() != ROOT / INDEX or name is None:
            raise SystemExit(f"Unexpected trust site: {span['file_name']}:{span['line_start']}")
        seen[name[1]] += 1
    if seen != TRUSTED:
        raise SystemExit(f"Verifier trust sites changed: {dict(seen)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT / "evidence/v16-application-refinement")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    verifier = os.environ.get("VERUS_BIN", "verus")
    sources = (ENTRY, "spec/v16_application_model.rs", INDEX, "src/v16_application.rs", "src/v16_limits.rs",
               "src/v16_prefix.rs", "src/payload.rs")
    hashes = {source: hashlib.sha256((ROOT / source).read_bytes()).hexdigest() for source in sources}
    (out / "source.sha256").write_text("".join(f"{digest}  {source}\n" for source, digest in hashes.items()))
    if hashes[INDEX] != INDEX_SHA256:
        raise SystemExit("The reviewed byte-index source has changed")
    if run([verifier, "--version"], out / "version.log"):
        raise SystemExit("Pinned verifier is unavailable")
    if run([verifier, "--no-cheating", "--error-format=json", "--crate-type=lib", ENTRY], out / "trust.jsonl") == 0:
        raise SystemExit("Expected pinned Verus to report the reviewed standard-library trust sites")
    audit(out / "trust.jsonl")
    print("Verified allowlist of seven standard-library boundary diagnostics")
    status = run([verifier, "--crate-type=lib", ENTRY], out / "verification.log")
    print((out / "verification.log").read_text(), end="")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
