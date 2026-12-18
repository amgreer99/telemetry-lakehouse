#!/usr/bin/env bash
# D9 follow-ups after run_d9.sh: Kafka 100x again with the fixed latency probe, and the Kafka-protocol brokers with
# the C2 producer's 25 ms linger switched off.   SYNTHETIC DATA ONLY.
set -uo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
D9=testbed/d9/d9.py
fresh() { docker rm -f d9-broker d9-lakectl >/dev/null 2>&1; ./lake.sh reset >/dev/null 2>&1; LAKE_NO_BUILD=1 ./lake.sh d0-up >/dev/null; python $D9 up "$1"; }
fresh nats; python $D9 backlog nats --data data/day-s0 --label nats-backlog-day
fresh iggy; python $D9 backlog iggy --data data/day-s0 --label iggy-backlog-day
fresh kafka; python $D9 backlog kafka --data data/day-s0 --label kafka-backlog-day
fresh kafka; python $D9 round kafka clean-100x --label kafka-clean-100x-probefix
fresh kafka; python $D9 round kafka duplicates-100x --label kafka-duplicates-100x-probefix
for b in kafka nisshi-sqlite nisshi-pg; do fresh $b; python $D9 round $b clean-10x --label $b-clean-10x-linger0; done
python testbed/d9/summarise.py results/d9 > results/d9/summary.md || true
# idle cost: no traffic, with nothing / lakectl / the probe attached
for b in kafka nisshi-sqlite nisshi-pg iggy nats; do fresh $b; python $D9 idle $b --label $b-idle; done
python testbed/d9/summarise.py results/d9 > results/d9/summary.md || true
