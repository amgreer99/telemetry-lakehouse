#!/usr/bin/env bash
# D9 broker bake-off: every broker through the same rounds, each on a freshly reset D0 stack.   SYNTHETIC DATA ONLY.
#   testbed/d9/run_d9.sh [brokers...]          default: kafka nisshi-sqlite nisshi-pg iggy nats
# Needs: ./lake.sh d0-up images, lakehouse-testbed (this branch) installed, data/tiny-s0 and data/day-s0 generated,
# NISSHI_BIN pointing at a nisshi 0.9.1 binary (cargo build --release --bin nisshi at tag v0.9.1).
set -uo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
BROKERS=${*:-kafka nisshi-sqlite nisshi-pg iggy nats}
D9=testbed/d9/d9.py

fresh() {   # empty lake and Kafka topics, D0 services up, then the broker under test
  docker rm -f d9-broker d9-lakectl >/dev/null 2>&1
  ./lake.sh reset >/dev/null 2>&1
  LAKE_NO_BUILD=1 ./lake.sh d0-up >/dev/null
  python $D9 up "$1"
}

for b in $BROKERS; do
  for s in clean-100x duplicates-100x clean-10x clean-1x; do
    fresh $b; python $D9 round $b $s --label $b-$s
  done
  fresh $b; python $D9 round $b clean-100x --label $b-restart --restart-at 60
  if [ "$b" = nats ]; then fresh $b; python $D9 round $b duplicates-100x --label nats-duplicates-100x-msgid; fi
  fresh $b; python $D9 backlog $b --data data/day-s0 --label $b-backlog-day
done
python testbed/d9/summarise.py results/d9 > results/d9/summary.md || true
