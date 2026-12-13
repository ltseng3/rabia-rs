#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
VERUS=${VERUS_BIN:-verus}
OUT="$ROOT/evidence/verus-$(date -u +%Y%m%dT%H%M%SZ)"; mkdir -p "$OUT"
if ! command -v "$VERUS" >/dev/null 2>&1; then echo 'BLOCKED: Verus unavailable' | tee "$OUT/status.txt"; exit 2; fi
"$VERUS" --version 2>&1 | tee "$OUT/version.txt"
sha256sum "$ROOT/spec/weak_mvc.rs" > "$OUT/source.sha256"
printf '%q ' "$VERUS" --no-cheating "$ROOT/spec/weak_mvc.rs" > "$OUT/command.txt"; echo >> "$OUT/command.txt"
set +e
"$VERUS" --no-cheating "$ROOT/spec/weak_mvc.rs" 2>&1 | tee "$OUT/verification.log"
status=${PIPESTATUS[0]}
set -e
echo "$status" > "$OUT/exit.txt"
exit "$status"
