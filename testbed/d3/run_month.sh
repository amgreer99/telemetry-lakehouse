#!/usr/bin/env bash
# D3 round on one dataset (default: 30 synthetic days). SYNTHETIC DATA ONLY. Resets the stack before every backfill.
set -uo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
DATA=${DATA:-../data/month-s0}
OUT=${OUT:-testbed/results/d3}
D3="python testbed/d3/d3.py"
run() { echo "== $*"; $D3 "$@" --data "$DATA" --out "$OUT" | tail -2 | cut -c1-400; }

# 1. one worker: backfill, then everything that needs a full lake
testbed/d3/reset.sh
run close --workers 1 --threads 4
for n in 1 2 4 8; do run scan --workers $n --threads $(( n >= 4 ? 1 : 4 / n )); done
for c in 1 10 50; do run q01 --clients $c --threads 1 --seconds 30; done
for n in 1 2 4 8; do run dbt --workers $n; done
run dbt --workers 4 --strategy append --label append
run dbt --workers 8 --strategy append --label append
run reprocess --workers 1 --threads 4
run reprocess --workers 4 --threads 1

# 2. backfill as lakectl does it today, N workers
for spec in "2 2" "4 1" "8 1" "4 4"; do
  set -- $spec; testbed/d3/reset.sh; run close --workers $1 --threads $2
done
# 3. the short-commit prototype
for spec in "1 4" "2 2" "4 1" "8 1"; do
  set -- $spec; testbed/d3/reset.sh; run close-short --workers $1 --threads $2
done
echo DONE
