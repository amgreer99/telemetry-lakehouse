#!/usr/bin/env bash
# D1 ingest head-to-head: every round config and backlog drain, each on a freshly reset stack.   SYNTHETIC DATA ONLY.
#   TESTBED=../lakehouse-testbed testbed/d1/run_d1.sh [paced|drain|scale|all]
# Arc (stacks/arc/run.sh) and Kafka Connect (stacks/iceberg-connect/run.sh) come from lakehouse-testbed; Connect is
# restarted after every reset because its config/offset/status topics live on the stack's Kafka.
set -euo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
TESTBED=${TESTBED:-../lakehouse-testbed}
WORK=${D1_WORK:-$HOME}
WHAT=${1:-all}

fresh() {   # fresh() <flush_s>: empty lake and topics, D0 services, our writer stopped unless asked for
  pkill -f ConnectDistributed 2>/dev/null || true
  ./lake.sh reset >/dev/null
  LAKECTL_FLUSH_S=${1:-60} LAKE_NO_BUILD=1 ./lake.sh d0-up
}
others_up() {
  docker compose stop lakectl live-edge >/dev/null 2>&1 || true
  docker compose exec -T postgres psql -U postgres -qc "CREATE DATABASE iceberg" >/dev/null 2>&1 || true
  rm -rf "$WORK/iceberg-wh"; mkdir -p "$WORK/iceberg-wh"
  "$TESTBED/stacks/iceberg-connect/run.sh" "$WORK/iceberg-connect-run"
  curl -sf localhost:8100/health >/dev/null || "$TESTBED/stacks/arc/run.sh" "$WORK/arc-run"
}

if [ "$WHAT" = paced ] || [ "$WHAT" = all ]; then
  for p in clean duplicates late messy; do fresh 60; testbed round --config testbed/rounds/d1-lakectl-60s-$p.toml; done
  for s in 10 300; do fresh $s; testbed round --config testbed/rounds/d1-lakectl-${s}s-clean.toml; done
  fresh 60; others_up; testbed round --config testbed/rounds/d1-others.toml
fi
if [ "$WHAT" = drain ] || [ "$WHAT" = all ]; then
  D=${D1_DRAIN_DATA:-data/day-s0}
  for w in 1 2 4; do fresh 60; python testbed/d1/drain.py --stack lakectl --workers $w --data $D --out results/d1/drain.jsonl --keep-logs results/d1/drain-logs; done
  for s in arc-msgpack arc-lp; do fresh 60; others_up; python testbed/d1/drain.py --stack $s --data $D --out results/d1/drain.jsonl; done
  fresh 60; others_up; python testbed/d1/drain.py --stack iceberg-connect --commit-s 10 --data $D --out results/d1/drain.jsonl
fi
if [ "$WHAT" = scale ] || [ "$WHAT" = all ]; then   # parallel lakectl: week-tier drains, then a commit storm
  for w in 1 2 4; do fresh 60; python testbed/d1/drain.py --stack lakectl --workers $w --data data/week-s0 --label lakectl-week-w$w --out results/d1/drain.jsonl --keep-logs results/d1/drain-logs; done
  for w in 1 2 4 8; do   # ~2,300-row batches as fast as possible: the catalog's commit ceiling
    fresh 60; python testbed/d1/drain.py --stack lakectl --workers $w --data data/tiny-s0 --poll-max 100 --max-rows 1500 --flush-s 1 \
      --label lakectl-storm-append-w$w --out results/d1/drain.jsonl --keep-logs results/d1/drain-logs
  done
fi
testbed report --results results/d1 >/dev/null || true
