#!/usr/bin/env bash
# Sweep independent pipeline lanes without silently changing CPU allocation.
set -euo pipefail
[[ -f Cargo.toml && -x ./bench-rabia-parallel.sh ]] || { echo "Run from repository root" >&2; exit 1; }
export REPLICAS="${REPLICAS:-3}"
export BATCHES="${BATCHES:-32}"
export CONSENSUS_BATCHES="${CONSENSUS_BATCHES:-1 4 8}"
export CORES_PER_REPLICA="${CORES_PER_REPLICA:-4}"
export RABIA_PIPELINE_ROUNDS="${RABIA_PIPELINE_ROUNDS:-2}"
root="${OUT:-bench-pipeline-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$root"
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
    cargo build --locked --release --bin rabia-server
fi
status=0
for lanes in ${PIPELINE_LANES:-1 2 4 8 16 32}; do
    [[ "$lanes" =~ ^[1-9][0-9]*$ ]] && (( lanes <= 64 )) || { echo "Invalid lane count: $lanes" >&2; exit 1; }
    for workers in ${CONSENSUS_WORKERS:-1}; do
        [[ "$workers" =~ ^[1-9][0-9]*$ ]] || { echo "Invalid worker count: $workers" >&2; exit 1; }
        if (( workers > lanes )); then
            echo "Skipping $lanes lanes / $workers workers (workers exceed lanes)"
            continue
        fi
        printf '\n=== lanes=%s consensus_workers=%s rounds=%s ===\n' "$lanes" "$workers" "$RABIA_PIPELINE_ROUNDS"
        RABIA_PIPELINE_LANES="$lanes" RABIA_CONSENSUS_WORKERS="$workers" \
            OUT="$root/lanes-$lanes-workers-$workers" SKIP_BUILD=1 ./bench-rabia-parallel.sh || status=1
    done
done
echo "Raw results: $root"
exit "$status"
