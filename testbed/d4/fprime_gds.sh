#!/usr/bin/env bash
# F Prime GDS for demo D4 with the lake's front-door plugin.   SYNTHETIC DATA ONLY.
#   testbed/d4/fprime_gds.sh <work dir with fprime.json, fprime-calibration.json, registry-fprime.json> <logs dir>
# Needs: pip install fprime-gds==4.4.1 and pip install -e lake/frontdoor/fprime_plugin; Kafka on $KAFKA.
# The GDS listens on 127.0.0.1:50000 (the synthetic spacecraft connects); GUI on 127.0.0.1:5005 because the GUI
# process is the one that writes recv.bin, which FD4 needs.
set -euo pipefail
here="$(cd "$(dirname "$0")/../.." && pwd)"
W="${1:?work dir}"; L="${2:?logs dir}"
rm -rf "$L"; mkdir -p "$L"
export PYTHONPATH="$here/lake${PYTHONPATH:+:$PYTHONPATH}"
export FRONTDOOR_SOURCE="${FRONTDOOR_SOURCE:-fprime}" FRONTDOOR_REGISTRY="$W/registry-fprime.json" \
  FRONTDOOR_FPRIME_DICTIONARY="$W/fprime.json" FRONTDOOR_FPRIME_CALIBRATION="$W/fprime-calibration.json" \
  FRONTDOOR_STATS="${FRONTDOOR_STATS:-$L/frontdoor-stats.json}" FRONTDOOR_METRICS_PORT="${FRONTDOOR_METRICS_PORT:-9465}"
cd "$W"
exec fprime-gds -n --dictionary "$W/fprime.json" --packet-set-name TestbedPackets -g html --gui-addr 127.0.0.1 \
  --gui-port 5005 --communication-selection ip --ip-address 127.0.0.1 --ip-port 50000 --framing-selection fprime \
  --logs "$L" --log-directly
