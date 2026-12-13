#!/usr/bin/env bash
# Must be run with locally available pinned repositories and installed tools.
# Captures unmodified proof runs and the corrected Ivy proof separately.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
if [[ $# != 2 ]]; then echo "usage: $0 /path/to/rabia /path/to/veil-CAV25" >&2; exit 2; fi
R=$(realpath "$1"); V=$(realpath "$2")
OUT="$ROOT/evidence/v0-reproduction-$(date -u +%Y%m%dT%H%M%SZ)"; mkdir -p "$OUT"
failed=0
run() {
  local label=$1; shift
  printf '%q ' "$@" > "$OUT/$label.command"; echo >> "$OUT/$label.command"
  local status=0
  "$@" > "$OUT/$label.log" 2>&1 || status=$?
  echo "$status" > "$OUT/$label.exit"
  echo "$label: exit $status"
  if [[ $status != 0 ]]; then failed=1; fi
}
check_blob() {
  local file=$1 expected=$2
  [[ $(git hash-object "$file") == "$expected" ]] || { echo "source mismatch: $file" >&2; exit 2; }
}
check_blob "$R/proofs/ivy/weak_mvc.ivy" f4faefd329246672f559f23d39e1992134410b40
check_blob "$R/proofs/coq/weak_mvc.v" 37394fd56c67b8280bac4e684f5de3807e57e970
check_blob "$V/Benchmarks/Veil/Rabia.lean" 83c3ace8daa0ea1e77518f418fb8f805860b64f0
check_blob "$V/Benchmarks/Veil/RabiaMore.lean" 291454e07965dccd431c2ff7a6f276c932b51e6e
cp "$R/proofs/ivy/weak_mvc.ivy" "$OUT/weak_mvc_original.ivy"
cp "$R/proofs/coq/weak_mvc.v" "$OUT/weak_mvc.v"
python3 "$ROOT/checks/patch_started_pred.py" "$OUT/weak_mvc_original.ivy" "$OUT/weak_mvc_corrected.ivy"
diff -u "$OUT/weak_mvc_original.ivy" "$OUT/weak_mvc_corrected.ivy" > "$OUT/started_pred.diff" || [[ $? == 1 ]]
run ivy_original ivy_check complete=fo "$OUT/weak_mvc_original.ivy"
run ivy_corrected ivy_check complete=fo "$OUT/weak_mvc_corrected.ivy"
(
  cd "$OUT"
  run coq_version coqc --version
  run coq_original coqc weak_mvc.v
  cat > assumptions.v <<'EOF'
Require Import weak_mvc.
Print Assumptions agreement_bc_invariant.
Print Assumptions validity_bc_invariant.
Print Assumptions agreement1_invariant.
Print Assumptions agreement2_invariant.
Print Assumptions validity_invariant.
EOF
  run coq_assumptions coqc assumptions.v
  echo "$failed" > "$OUT/coq.status"
)
[[ $(cat "$OUT/coq.status") == 0 ]] || failed=1
(
  cd "$V"
  run lean_version lake env lean --version
  run veil_protocol lake build Benchmarks.Veil.Rabia
  run veil_more lake build Benchmarks.Veil.RabiaMore
  echo "$failed" > "$OUT/veil.status"
)
[[ $(cat "$OUT/veil.status") == 0 ]] || failed=1
printf 'process failure flag=%s\n' "$failed" | tee "$OUT/status.txt"
echo 'Manual gate: inspect all logs, including documented unused WP unknown in RabiaMore.lean, theorem assumptions, and no other unknown/errors; exit 0 alone does not establish V0.'
exit "$failed"
