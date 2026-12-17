#!/usr/bin/env bash
# D3 per-core scaling on one host (SYNTHETIC DATA ONLY): the stack's containers pinned to CPU 3, worker i pinned to
# CPU i of 0..2 with one DuckDB thread. 1, 2 and 3 pinned workers stand in for 1, 2 and 3 one-core hosts sharing one
# catalog and one store. Resets the stack before every backfill.
set -uo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake D3_PIN=0,1,2
DATA=${DATA:-../data/month-s0}
OUT=${OUT:-testbed/results/d3-pinned}
D3="python testbed/d3/d3.py"
run() { echo "== $*"; $D3 "$@" --data "$DATA" --out "$OUT" | tail -2 | cut -c1-400; }
pin_stack() { for c in $(docker compose ps -q); do docker update --cpuset-cpus 3 "$c" >/dev/null; done; }

for n in 1 2 3; do testbed/d3/reset.sh; pin_stack; run close-short --workers $n --threads 1; done
for n in 1 2 3; do run scan --workers $n --threads 1; done
for n in 1 2 3; do run dbt --workers $n --strategy append; done
for c in 1 3 10; do run q01 --clients $c --threads 1 --seconds 30; done
echo DONE
