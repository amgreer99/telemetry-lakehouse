#!/usr/bin/env bash
# Demo D0 round: every tier, both read paths of our stack, and the testbed's duckdb-parquet reference on the same box.
# Usage: testbed/run_d0.sh <datasets-dir> <results-dir> [tiers...]     (datasets from `testbed generate`)
# Resets the stack before each tier so each load starts from an empty lake. SYNTHETIC DATA ONLY.
set -euo pipefail
cd "$(dirname "$0")/.."
DATA=$1; OUT=$2; shift 2
TIERS=${*:-tiny day week}
export PYTHONPATH=lake
for t in $TIERS; do
  ./lake.sh reset >/dev/null
  LAKE_NO_BUILD=${LAKE_NO_BUILD:-1} ./lake.sh d0-up
  for m in catalog keys; do
    echo "== $t telemetry-lakehouse ($m)"
    python testbed/d0.py --data "$DATA/$t-s0" --out "$OUT/$t-s0" --read "$m" --runs 4
  done
  echo "== $t duckdb-parquet (reference)"
  python testbed/d0.py --data "$DATA/$t-s0" --out "$OUT/$t-s0" --adapter duckdb-parquet --runs 4
done
