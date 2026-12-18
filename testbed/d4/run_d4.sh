#!/usr/bin/env bash
# D4 front-door connectors: every connector x scenario, each on a freshly reset lake.   SYNTHETIC DATA ONLY.
#   TESTBED=../lakehouse-testbed testbed/d4/run_d4.sh <dataset dir> [results dir]
# Needs the D0 images built, Java 17+ (Yamcs downloads itself), pip install fprime-gds==4.4.1 yamcs-client==2.2.0
# psutil, and pip install -e lake/frontdoor/fprime_plugin.
set -euo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
DATA=${1:?dataset dir, e.g. data/tiny-s0 with answers for profile replay}
OUT=${2:-testbed/results/d4}
mkdir -p "$OUT"
for s in clean-paced replay-paced clean-asap; do
  for c in synthetic yamcs fprime; do
    python testbed/d4/d4.py --data "$DATA" --connector $c --scenario $s --out "$OUT/runs.jsonl" 2>&1 | grep -v "closed 20" || true
  done
done
# F Prime dump paced at 50,000 rows/s (an unpaced dump loses packets inside the GDS; see docs/d4-front-doors.md)
python testbed/d4/d4.py --data "$DATA" --connector fprime --scenario replay-paced --dump-rows-per-s 50000 \
  --out "$OUT/runs.jsonl" 2>&1 | grep -v "closed 20" || true
