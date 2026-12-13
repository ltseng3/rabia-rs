#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 checks/check_parametric.py | tee evidence/parametric.log
python3 checks/check_histories.py | tee evidence/histories.log
