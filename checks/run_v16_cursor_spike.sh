#!/usr/bin/env bash
# Isolated feasibility probes, not production acceptance. Every probe status
# is preserved; a zero orchestration exit never substitutes for a proof pass.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT="$ROOT/evidence/v16-cursor"
VERUS="${VERUS_BIN:?set VERUS_BIN to pinned release}"
NIGHTLY=nightly-2026-10-18
mkdir -p "$OUT"
cd "$ROOT"
git rev-parse HEAD | tee "$OUT/commit.txt"
rustc -Vv | tee "$OUT/stable.txt"
"$VERUS" --version | tee "$OUT/verus.txt"
sha256sum checks/run_v16_cursor_spike.sh experiments/cursor-spike/*.rs Cargo.toml Cargo.lock \
    | tee "$OUT/source.sha256"
unset RUSTC_BOOTSTRAP
probe() {
    local name=$1; shift
    printf '%q ' "$@" > "$OUT/$name.command"; printf '\n' >> "$OUT/$name.command"
    set +e
    "$@" > "$OUT/$name.log" 2>&1
    local status=$?
    set -e
    printf '%s\n' "$status" | tee "$OUT/$name.exit"
    cat "$OUT/$name.log"
    printf '%s exit=%s\n' "$name" "$status" | tee -a "$OUT/summary.txt"
}
: > "$OUT/summary.txt"
probe primitive_verus "$VERUS" --no-cheating --crate-type=lib experiments/cursor-spike/control.rs
probe range_verus "$VERUS" --no-cheating --crate-type=lib experiments/cursor-spike/range.rs
# Negative control only meaningful after the positive proof succeeds.
if [[ $(cat "$OUT/range_verus.exit") == 0 ]]; then
    python3 - "$OUT/range_mutant.rs" <<'PY'
from pathlib import Path
import sys
source = Path("experiments/cursor-spike/range.rs").read_text()
old = "if key >= hi {"
assert source.count(old) == 1
Path(sys.argv[1]).write_text(source.replace(old, "if key > hi {"))
PY
    probe range_mutation "$VERUS" --no-cheating --crate-type=lib "$OUT/range_mutant.rs"
fi
# Use the exact same sources, original lockfile and dependency declarations.
# Separate temporary crates; never change the production pin.
probe install_nightly rustup toolchain install "$NIGHTLY" --profile minimal
if [[ $(cat "$OUT/install_nightly.exit") != 0 ]]; then
    echo 'BLOCKED: nightly installation failed' | tee -a "$OUT/summary.txt"
    exit 0
fi
probe nightly_version rustc +"$NIGHTLY" -Vv
probe byte_compile rustc +"$NIGHTLY" --edition=2024 --test experiments/cursor-spike/bytes.rs -o "$OUT/bytes"
if [[ $(cat "$OUT/byte_compile.exit") == 0 ]]; then
    probe byte_test "$OUT/bytes" --nocapture
fi
for name in control range; do
    crate="$OUT/$name-crate"
    mkdir -p "$crate/src"
    cp Cargo.toml Cargo.lock "$crate/"
    cp "experiments/cursor-spike/$name.rs" "$crate/src/lib.rs"
    cmp "experiments/cursor-spike/$name.rs" "$crate/src/lib.rs"
    probe "${name}_cargo" cargo +"$NIGHTLY" test --locked --manifest-path "$crate/Cargo.toml" --lib
done
# Test the verifier's own executable compilation path too; no bootstrap override.
probe control_verus_compile "$VERUS" --no-cheating --compile --crate-type=lib \
    -o "$OUT/libcursor_control.rlib" experiments/cursor-spike/control.rs
