#!/usr/bin/env bash
# Run D0 round configs through the testbed harness, each on a freshly reset stack (empty lake, empty topics).
# Usage: testbed/run_round.sh testbed/rounds/d0-history-day.toml [more configs...]     SYNTHETIC DATA ONLY.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=lake
for cfg in "$@"; do
  ./lake.sh reset >/dev/null
  LAKE_NO_BUILD=${LAKE_NO_BUILD:-1} ./lake.sh d0-up
  testbed round --config "$cfg"
done
