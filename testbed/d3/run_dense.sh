#!/usr/bin/env bash
# D3 memory per worker at mission density (SYNTHETIC DATA ONLY): two dense days (643 channels, 5x rates, 211 M rows
# a day). Today's close-day holds a whole day in memory; the prototype builds it packet by packet.
# (A run with memory_limit=5GB and spill was stopped by hand: one worker spilled more than 28 GB to /tmp in 5 minutes.)
set -uo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
DATA=${DATA:-../data/dense2-s0}
OUT=${OUT:-testbed/results/d3}
run() { echo "== $*"; python testbed/d3/d3.py "$@" --data "$DATA" --out "$OUT" | tail -1 | cut -c1-300; }
testbed/d3/reset.sh; run close --workers 1 --threads 4
testbed/d3/reset.sh; run close-short --workers 1 --threads 4 --per-packet --label per-packet
testbed/d3/reset.sh; run close-short --workers 2 --threads 2 --per-packet --label per-packet
echo DONE
