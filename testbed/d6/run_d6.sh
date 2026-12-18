#!/usr/bin/env bash
# D6 observable ingest with OpenTelemetry: every run, each on a freshly reset stack.   SYNTHETIC DATA ONLY.
#   TESTBED=../lakehouse-testbed testbed/d6/run_d6.sh [side|paced|drain|replay|extra|all]
# Run testbed/d6/sample.py alongside for backend CPU and memory. Write-up: docs/d6-observability.md.
# The side-stack (Collector + three backends, testbed/d6/compose.yml) stays up across resets; ./lake.sh reset only
# touches the lake's own compose project. OTel is switched per run: "on" adds compose.lake-otel.yml to COMPOSE_FILE
# (lakectl exports OTLP to the Collector) and TESTBED_OTEL=1 (the feeder adds counters, spans and trace headers).
set -euo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
WHAT=${1:-all}
OUT=results/d6
mkdir -p "$OUT"

otel_on() {
  export COMPOSE_FILE=docker-compose.yml:testbed/d6/compose.lake-otel.yml TESTBED_OTEL=1 \
         OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 OTEL_SERVICE_NAME=testbed-feeder
}
otel_off() {
  export COMPOSE_FILE=docker-compose.yml
  unset TESTBED_OTEL OTEL_EXPORTER_OTLP_ENDPOINT OTEL_SERVICE_NAME || true
}
fresh() {   # empty lake and topics, D0 services; lakectl gets OTel only when the overlay is in COMPOSE_FILE
  ./lake.sh reset >/dev/null
  LAKE_NO_BUILD=1 ./lake.sh d0-up
}

if [ "$WHAT" = side ] || [ "$WHAT" = all ]; then
  [ -n "$(docker images -q d6/duckdb-otlp:0.10.0)" ] || testbed/d6/build_duckdb_otlp.sh
  docker compose -p d6obs -f testbed/d6/compose.yml up -d
fi
if [ "$WHAT" = paced ] || [ "$WHAT" = all ]; then
  otel_off; fresh; testbed round --config testbed/rounds/d6-clean-off.toml
  otel_on;  fresh; testbed round --config testbed/rounds/d6-clean-on.toml
  # the replay profile, with offsets also committed to Kafka (LAKECTL_KAFKA_COMMIT=1) so kafkametrics can see lag
  otel_on; LAKECTL_KAFKA_COMMIT=1 fresh; testbed round --config testbed/rounds/d6-replay-on.toml
fi
if [ "$WHAT" = drain ] || [ "$WHAT" = all ]; then   # writer overhead: 1 worker, OTel off/on alternating; then 4 workers on
  D=${D6_DRAIN_DATA:-data/day-s0}
  for i in 1 2 3; do
    otel_off; fresh; python testbed/d1/drain.py --stack lakectl --workers 1 --data $D --label otel-off-w1 --out $OUT/drain.jsonl
    otel_on;  fresh; python testbed/d1/drain.py --stack lakectl --workers 1 --data $D --label otel-on-w1 --out $OUT/drain.jsonl
  done
  otel_on; fresh
  OTEL_METRIC_EXPORT_INTERVAL=2000 python testbed/d1/drain.py --stack lakectl --workers 4 --data $D --label otel-on-w4 \
      --out $OUT/drain.jsonl --keep-logs $OUT/drain-logs
fi
if [ "$WHAT" = replay ] || [ "$WHAT" = all ]; then
  otel_on; fresh; python testbed/d6/replay_trace.py --data data/tiny-s0 --minutes 30 --out $OUT/replay_trace.json
fi
if [ "$WHAT" = extra ] || [ "$WHAT" = all ]; then   # trace-header bytes on Kafka; the four questions to every backend
  otel_on; fresh; python testbed/d6/header_bytes.py --data data/tiny-s0 --out $OUT/header_bytes.json
  python testbed/d6/four_questions.py --minutes ${D6_WINDOW_MIN:-30} --out $OUT/four_questions.json
  curl -s localhost:18888/metrics | grep -E "^otelcol_(exporter_sent|exporter_send_failed|receiver_accepted|receiver_refused)" \
      > $OUT/collector-self-metrics.txt || true
fi
testbed report --results $OUT >/dev/null || true
