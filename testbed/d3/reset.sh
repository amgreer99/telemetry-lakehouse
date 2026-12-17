#!/usr/bin/env bash
# Empty lake for a D3 backfill run: reset the D0 stack and bring it up again (about 40 s). SYNTHETIC DATA ONLY.
set -euo pipefail
cd "$(dirname "$0")/../.."
./lake.sh reset >/dev/null 2>&1
LAKE_NO_BUILD=${LAKE_NO_BUILD:-1} ./lake.sh d0-up >/dev/null 2>&1
echo "stack reset"
