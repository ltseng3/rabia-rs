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
import tomllib


ROOT = Path(__file__).resolve().parents[1]
ENTRY = "spec/v16_application_entry.rs"
INDEX = "src/v16_index.rs"
INDEX_SHA256 = "6bdb90261403fa90d2037db0feadc9d577fae9a66851bf2eeaebd1fb67b7acd4"
TRUSTED = Counter(("own_key", "get", "insert", "remove", "range", "view", "next"))
DIAGNOSTIC = "external_body/assume_specification not allowed with --no-cheating"
VERUS_VERSION = "0.2026.10.18.7d82994"
VERUS_REV = "7d829946231d6413a398f6e4160cdfe951261dad"
RUST_VERSION = "1.99.1"
PROOF_MODULES = {
    "application_order": "src/application_order.rs",
    "application_slot": "src/application_slot.rs",
    "batch_id": "src/batch_id.rs",
    "kv": "src/kv.rs",
    "payload": "src/payload.rs",
    "v16_application_model": "spec/v16_application_model.rs",
    "v16_index": INDEX,
    "v16_limits": "src/v16_limits.rs",
    "v16_prefix": "src/v16_prefix.rs",
    "v16_application": "src/v16_application.rs",
}
CARGO_ROUTING = ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "src/lib.rs", "src/rules.rs")
# Token digests of the Rust code outside verus!, other than unconditional
# imports and #[cfg(test)] modules. These are reviewed exclusions, not proof.
EXCLUDED = {
    # Standalone abstract-model entry and Rust-only Default delegations.
    "spec/v16_application_model.rs": "550c6a11c20d37730b01f9d788dd41118b368f0813001e935e2a53640a8e0c06",
    "src/application_order.rs": "0bf345602e042f2ece5a75ef3376f7c0182b3ff677cb37d8294b12b6b7c15799",
    "src/kv.rs": "ca7d259656fee095c01d3fcca260704ccbe2d15f1e5b85d8bb58cc4b049b6762",
    # Payload runtime utilities and traits, and the thin ordered Slot wrapper.
    "src/payload.rs": "4cd2b045ad98e03a666ffb769a5a6d53e8778642238ec0991209092cea90b3f7",
    "src/v16_application.rs": "078fb1b1a6514992e62f007a2bf901ed7a4fbfac919279d00f577022c7664cc8",
    # The cfg-gated import refers only to erased proof definitions.
    "src/v16_prefix.rs": "046f1fadf483af67fee4283e5b20a347d311dc5b36903c59ed4ba4c6a0614ec9",
}
SAFE_LINTS = {
    ("dead_code",),
    ("unexpected_cfgs",),
    ("clippy", "::", "ptr_arg"),
    ("clippy", "::", "manual_map"),
}
SAFE_DERIVES = {"Clone", "Copy", "Debug", "Eq", "Hash", "Ord", "PartialEq", "PartialOrd"}
BUILTIN_MACROS = {"assert", "assert_eq", "assert_ne", "matches", "panic", "seq", "set", "vec"}
PREFIX_KEYWORDS = {"else", "ensures", "if", "implies", "invariant", "match", "requires", "return", "while"}
BYPASS_TOKENS = {"admit", "assume", "assume_specification", "axiom", "inline_air_stmt", "macro", "macro_rules"}
GROUPS = {"(": ")", "[": "]", "{": "}"}
TOKEN = re.compile(
    r'\s+|//[^\n]*|/\*'
    r'|(?:br|cr|r)(?P<hashes>\#*)"(?s:.*?)"(?P=hashes)'
    r'|(?:b|c)?"(?:\\[\s\S]|[^"\\])*"'
    r"|b?'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|[^\n])|[^'\\\n])'"
    r"|(?:r\#)?[^\W\d]\w*|'[^\W\d]\w*|::|[^\s]"
)
BLOCK_COMMENT = re.compile(r"/\*|\*/")


class SourceAuditError(ValueError):
    pass


def rust_tokens(source):
    """Keep Rust tokens, ignoring whitespace and comments but preserving literals."""
    tokens = []
    offset = 0
    while offset < len(source):
        match = TOKEN.match(source, offset)
        token = match[0]
        offset = match.end()
        if token == "/*":
            depth = 1
            while depth:
                close = BLOCK_COMMENT.search(source, offset)
                if close is None:
                    raise SourceAuditError("Unterminated Rust block comment")
                offset = close.end()
                depth += 1 if close[0] == "/*" else -1
        elif not token.isspace() and not token.startswith("//"):
            tokens.append(token.removeprefix("r#") if token.startswith("r#") and '"' not in token else token)
    return tuple(tokens)


def groups(tokens):
    ends = {}
    stack = []
    for i, token in enumerate(tokens):
        if token in GROUPS:
            stack.append((i, GROUPS[token]))
        elif token in GROUPS.values():
            if not stack or stack[-1][1] != token:
                raise SourceAuditError("Unbalanced Rust delimiters")
            start, _ = stack.pop()
            ends[start] = i + 1
    if stack:
        raise SourceAuditError("Unbalanced Rust delimiters")
    return ends


def attribute(tokens, ends, i):
    bracket = i + (2 if tokens[i:i + 2] == ("#", "!") else 1)
    if tokens[bracket:bracket + 1] != ("[",):
        return None
    end = ends[bracket]
    return tokens[bracket + 1:end - 1], end


def audit_verus_block(tokens, source):
    ends = groups(tokens)
    for i, token in enumerate(tokens):
        if token in BYPASS_TOKENS:
            raise SourceAuditError(f"{source}: unexpected proof bypass token {token}")
        if token == "#" and (attr := attribute(tokens, ends, i)):
            args, _ = attr
            if args[:1] == ("trigger",):
                continue
            if args[:2] == ("allow", "(") and args[-1:] == (")",) and args[2:-1] in SAFE_LINTS:
                continue
            if args[:2] == ("derive", "(") and args[-1:] == (")",):
                if set(args[2:-1]) <= SAFE_DERIVES | {","}:
                    continue
            raise SourceAuditError(f"{source}: unexpected attribute inside verus!: {args}")
        if tokens[i + 1:i + 2] == ("!",) and tokens[i + 2:i + 3] in (("(",), ("[",), ("{",)):
            if token.isidentifier() and token not in BUILTIN_MACROS | PREFIX_KEYWORDS:
                raise SourceAuditError(f"{source}: unexpected macro {token}!")
        if token == "mod" or tokens[i:i + 2] == ("extern", "crate"):
            raise SourceAuditError(f"{source}: nested proof module or extern crate")
        if token == "use":
            audit_import(tokens[i:tokens.index(";", i) + 1], source)


def audit_import(tokens, source):
    if tokens == ("use", "vstd", "::", "prelude", "::", "*", ";"):
        return
    guarded = BUILTIN_MACROS | SAFE_DERIVES | {"!", "*", "as", "verus"}
    if tokens[1] not in {"core", "crate", "std", "vstd"} or guarded.intersection(tokens):
        raise SourceAuditError(f"{source}: unexpected import that may alter macro resolution")


def digest_tokens(tokens):
    return hashlib.sha256(json.dumps(tokens, separators=(",", ":")).encode()).hexdigest()


def audit_module(source, text):
    tokens = rust_tokens(text)
    ends = groups(tokens)
    excluded = []
    verified_blocks = 0
    i = 0
    while i < len(tokens):
        if tokens[i:i + 3] == ("verus", "!", "{"):
            end = ends[i + 2]
            audit_verus_block(tokens[i + 3:end - 1], source)
            verified_blocks += 1
            i = end
        elif tokens[i:i + 8] == ("#", "[", "cfg", "(", "test", ")", "]", "mod"):
            if tokens[i + 8:i + 10] != ("tests", "{"):
                raise SourceAuditError(f"{source}: unexpected test-only module")
            i = ends[i + 9]
        elif tokens[i:i + 1] == ("use",) or tokens[i:i + 2] == ("pub", "use"):
            end = tokens.index(";", i) + 1
            if tokens[i - 1:i] == ("]",):
                # Keep attributed imports in the reviewed exclusions.
                excluded.extend(tokens[i:end])
            else:
                audit_import(tokens[i + (tokens[i] == "pub"):end], source)
            i = end
        else:
            end = ends.get(i, i + 1)
            excluded.extend(tokens[i:end])
            i = end
    if not verified_blocks:
        raise SourceAuditError(f"{source}: no verified verus! blocks")
    return digest_tokens(excluded) if excluded else None


def proof_entry_tokens():
    parts = []
    for module, source in PROOF_MODULES.items():
        if source.startswith("src/"):
            parts.append(f'#[path = "../{source}"]')
        parts.append(f"mod {module};")
    return rust_tokens("\n".join(parts))


def cargo_route(tokens, route):
    """Require the route once, unconditionally, at the module level."""
    matches = []
    pending = []
    ends = groups(tokens)
    i = 0
    while i < len(tokens):
        if tokens[i] == "#" and (attr := attribute(tokens, ends, i)):
            args, end = attr
            if args[:1] == ("macro_use",):
                raise SourceAuditError("Unexpected Cargo macro import in module routing")
            if tokens[i:i + 2] == ("#", "!"):
                if args[:1] in (("cfg",), ("cfg_attr",)):
                    raise SourceAuditError("Conditional Cargo module root")
            else:
                pending.append(args)
            i = end
        elif tokens[i:i + 2] in (("include", "!"), ("macro_rules", "!")):
            raise SourceAuditError("Unexpected Cargo macro expansion in module routing")
        elif tokens[i] == "pub":
            i += 1
            if tokens[i:i + 1] == ("(",):
                i = ends[i]
        elif tokens[i:i + len(route)] == route:
            matches.append(tuple(pending))
            pending.clear()
            i += len(route)
        else:
            pending.clear()
            i = ends.get(i, i + 1)
    return matches


def audit_sources(text):
    if hashlib.sha256(text[INDEX].encode()).hexdigest() != INDEX_SHA256:
        raise SourceAuditError("The reviewed byte-index source has changed")
    if rust_tokens(text[ENTRY]) != proof_entry_tokens():
        raise SourceAuditError("Unexpected V16 application proof module graph")
    manifest = tomllib.loads(text["Cargo.toml"])
    lock = tomllib.loads(text["Cargo.lock"])
    toolchain = tomllib.loads(text["rust-toolchain.toml"])
    git = "https://github.com/verus-lang/verus.git"
    if manifest.get("lib", {}).get("path") != "src/lib.rs":
        raise SourceAuditError("Unexpected Cargo library entry")
    if (
        toolchain["toolchain"]["channel"] != RUST_VERSION
        or manifest["dependencies"]["vstd"] != {"git": git, "rev": VERUS_REV}
        or [p.get("source") for p in lock["package"] if p["name"] == "vstd"]
        != [f"git+{git}?rev={VERUS_REV}#{VERUS_REV}"]
    ):
        raise SourceAuditError("Unexpected Rust or vstd toolchain pin")
    lib = rust_tokens(text["src/lib.rs"])
    rules = rust_tokens(text["src/rules.rs"])
    for module in sorted(PROOF_MODULES.keys() - {"v16_application_model", "payload"} | {"rules"}):
        route = ("mod", module, ";")
        if cargo_route(lib, route) != [()]:
            raise SourceAuditError(f"Unexpected Cargo module route for {module}")
    if cargo_route(lib, ("use", "rules", "::", "payload", ";")) != [()]:
        raise SourceAuditError("Unexpected Cargo re-export of payload")
    if cargo_route(rules, ("mod", "payload", ";")) != [(("path", "=", '"payload.rs"'),)]:
        raise SourceAuditError("Unexpected Cargo file route for payload")
    seen = {}
    for source in PROOF_MODULES.values():
        if source == INDEX:
            # The whole adapter, including its test-only getter, is locked.
            continue
        exclusions = audit_module(source, text[source])
        if exclusions:
            seen[source] = exclusions
    if seen != EXCLUDED:
        differences = [name for name in seen.keys() | EXCLUDED.keys() if seen.get(name) != EXCLUDED.get(name)]
        raise SourceAuditError(f"Changed code outside the verified verus! blocks: {', '.join(sorted(differences))}")
    return seen


def read_sources():
    text = {}
    for source in (ENTRY, *PROOF_MODULES.values(), *CARGO_ROUTING):
        path = ROOT / source
        if path.resolve() != path:
            raise SourceAuditError(f"Unexpected redirected source: {source}")
        text[source] = path.read_bytes().decode("utf-8")
    return text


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
    try:
        sources = read_sources()
        exclusions = audit_sources(sources)
    except (OSError, ValueError, KeyError) as error:
        raise SystemExit(f"V16 source audit failed: {error}") from error
    hashes = {source: hashlib.sha256(text.encode()).hexdigest() for source, text in sources.items()}
    (out / "source.sha256").write_text("".join(f"{digest}  {source}\n" for source, digest in hashes.items()))
    (out / "source-audit.json").write_text(json.dumps({
        "proof_modules": PROOF_MODULES,
        "cargo_routing": CARGO_ROUTING,
        "excluded_code_token_sha256": exclusions,
        "trusted_index_sha256": INDEX_SHA256,
    }, indent=2) + "\n")
    print("Verified source closure, shared Cargo routes, and reviewed exclusions")
    if run([verifier, "--version"], out / "version.log"):
        raise SystemExit("Pinned verifier is unavailable")
    version = (out / "version.log").read_text()
    if (
        not re.search(rf"^\s*Version: {re.escape(VERUS_VERSION)}$", version, re.MULTILINE)
        or not re.search(rf"^\s*Toolchain: {re.escape(RUST_VERSION)}(?:-|\s|$)", version, re.MULTILINE)
    ):
        raise SystemExit("Unexpected verifier or verifier Rust version")
    if run([verifier, "--no-cheating", "--error-format=json", "--crate-type=lib", ENTRY], out / "trust.jsonl") == 0:
        raise SystemExit("Expected pinned Verus to report the reviewed standard-library trust sites")
    audit(out / "trust.jsonl")
    print("Verified allowlist of seven standard-library boundary diagnostics")
    status = run([verifier, "--crate-type=lib", ENTRY], out / "verification.log")
    print((out / "verification.log").read_text(), end="")
    if read_sources() != sources:
        raise SystemExit("V16 source closure changed while verification was running")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
