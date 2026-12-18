#!/usr/bin/env bash
# Demo D8 (database or files): one side at a time, so each server has the box to itself.   SYNTHETIC DATA ONLY.
#   testbed/d8/run_d8.sh lake | questdb | questdb-zstd | iotdb | questdb-probe | all
# Data: testbed generate --tier dense-day --out data/dense-day-s0 && testbed answers --data data/dense-day-s0
# QuestDB and IoTDB keep their files under $D8_DIR (default /home/user/d8) so their bytes can be counted.
# QuestDB's copy root is realpath(data); it must equal the adapter's copy_root_host (/home/user/data in the round configs).
set -euo pipefail
cd "$(dirname "$0")/../.."
D8_DIR=${D8_DIR:-/home/user/d8}
DATA_ROOT=$(realpath data)
QDB_IMAGE=questdb/questdb:10.2.0
IOTDB_IMAGE=apache/iotdb:2.0.12-standalone

stop_all() {
  docker rm -f questdb iotdb >/dev/null 2>&1 || true
  docker compose stop >/dev/null 2>&1 || true
}

lake() {
  stop_all
  ./lake.sh reset >/dev/null 2>&1 || true
  LAKE_NO_BUILD=${LAKE_NO_BUILD:-1} ./lake.sh d0-up
  PYTHONPATH=lake testbed round --config testbed/rounds/d8-dense-lake.toml
}

questdb() {   # $1: extra docker run arguments (questdb-zstd passes the Parquet codec)
  stop_all
  sudo rm -rf "$D8_DIR/questdb" && mkdir -p "$D8_DIR/questdb"
  docker run -d --name questdb -p 127.0.0.1:9000:9000 -e QDB_TELEMETRY_ENABLED=false -e QDB_CAIRO_SQL_COPY_ROOT=/data \
    -v "$DATA_ROOT":/data:ro -v "$D8_DIR/questdb":/var/lib/questdb ${1:-} "$QDB_IMAGE" >/dev/null
  until curl -sf -G 127.0.0.1:9000/exec --data-urlencode 'query=select 1' >/dev/null; do sleep 1; done
  if [ "${2:-}" = /dev/null ]; then
    python - <<'PY'
import json
from lakehouse_testbed.adapters.questdb import QuestDB
m = json.load(open("data/dense-day-s0/manifest.json"))
QuestDB(reload=True, visible_timeout_s=3600).load("data/dense-day-s0", m)
PY
    python testbed/d8/questdb_q01_probe.py data/dense-day-s0 | tee results/d8/questdb-q01-probe.json
    return
  fi
  testbed round --config "${2:-testbed/rounds/d8-dense-questdb.toml}"
}

questdb_probe() {   # the Q01 follow-up: load the native table outside the harness, then questdb_q01_probe.py
  questdb "" /dev/null
}

iotdb() {
  stop_all
  sudo rm -rf "$D8_DIR/iotdb" && mkdir -p "$D8_DIR/iotdb"/{data,logs}
  # Host network: the DataNode advertises its RPC address to clients, so a published port alone is not enough.
  docker run -d --name iotdb --network host -e cn_internal_address=127.0.0.1 -e dn_internal_address=127.0.0.1 \
    -e dn_rpc_address=127.0.0.1 -e cn_seed_config_node=127.0.0.1:10710 -e dn_seed_config_node=127.0.0.1:10710 \
    -v "$D8_DIR/iotdb/data":/iotdb/data -v "$D8_DIR/iotdb/logs":/iotdb/logs "$IOTDB_IMAGE" >/dev/null
  until docker logs iotdb 2>&1 | grep -q "DataNode started"; do sleep 2; done
  testbed round --config testbed/rounds/d8-dense-iotdb.toml
}

case "${1:-all}" in
  lake) lake ;;
  questdb) questdb ;;
  questdb-zstd) questdb "-e QDB_CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC=ZSTD" testbed/rounds/d8-dense-questdb-zstd.toml ;;
  iotdb) iotdb ;;
  questdb-probe) questdb_probe ;;
  all) lake; questdb; questdb-zstd; iotdb; questdb_probe; stop_all ;;
  *) echo "usage: $0 lake|questdb|questdb-zstd|iotdb|questdb-probe|all"; exit 2 ;;
esac
