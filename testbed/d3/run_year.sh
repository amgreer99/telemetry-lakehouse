#!/usr/bin/env bash
# D3 at a year of history (365 synthetic days, 4.0 B rows at the example lakehouse's rate). SYNTHETIC DATA ONLY.
# Backfill with the short-commit, packet-by-packet prototype, then Q05/Q09 by 1 process and by pinned workers.
set -uo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
DATA=${DATA:-../data/year-s0}
run() { echo "== $*"; python testbed/d3/d3.py "$@" --data "$DATA" | tail -3 | cut -c1-300; }
pin_stack() { for c in $(docker compose ps -q); do docker update --cpuset-cpus "$1" "$c" >/dev/null; done; }
testbed/d3/reset.sh
run close-short --workers 2 --threads 2 --per-packet --label per-packet --out testbed/results/d3
run scan --workers 1 --threads 4 --repeats 1 --out testbed/results/d3
pin_stack 3
D3_PIN=0,1,2 run scan --workers 3 --threads 1 --repeats 1 --out testbed/results/d3-pinned
D3_PIN=0,1,2 run scan --workers 1 --threads 1 --repeats 1 --out testbed/results/d3-pinned
pin_stack 0-3
echo DONE
