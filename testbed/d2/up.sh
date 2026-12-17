#!/usr/bin/env bash
# Demo D2 servers: every query front on fixed ports, plus an emulated lab link in front of each.   SYNTHETIC DATA ONLY.
#
#   testbed/d2/up.sh <dataset dir> <iceberg warehouse dir>      after ./lake.sh d0-up and a D0 history load
#   testbed/d2/up.sh down
#
# Direct ports (server next to the data)          Over the link (+1 ms each way per connection, toxiproxy;
#                                                   100 Mbit/s each way shared by all link ports, tc htb on lo)
#   32001 Flight SQL front  -> testbed Parquet        42001
#   32002 Flight SQL front  -> our DuckLake catalog   42002
#   32003 Flight SQL front  -> our static keys        42003
#   32004 Flight SQL front  -> Iceberg copy           42004
#   32011 Quack             -> testbed Parquet        42011
#   32012 Quack             -> our DuckLake catalog   42012
#   31337 GizmoSQL (Flight SQL, its own DuckDB 1.5.6) -> testbed Parquet   41337
#    4003 GreptimeDB PostgreSQL wire                  14003
#    8100 Arc HTTP (Arrow IPC)                        18100
#   50051 Arc Flight SQL (unreleased main, 4f9f84e)   60051
#    8080 Apache (our S3 front door for readers)      18080
#    5433 PostgreSQL (DuckLake catalog)               15433
# GreptimeDB and Arc are started by their own scripts in lakehouse-testbed (stacks/greptimedb, stacks/arc).
set -euo pipefail
cd "$(dirname "$0")/../.."
export PYTHONPATH=lake
RUN=${D2_RUN:-/tmp/d2-run}
mkdir -p "$RUN"
TOK=${D2_QUACK_TOKEN:-testbed-quack-token}
PW=${D2_PASSWORD:-testbed-password}

down() {
  for f in "$RUN"/*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true; rm -f "$f"; done
  docker rm -f d2-gizmosql >/dev/null 2>&1 || true
  sudo tc qdisc del dev lo root 2>/dev/null || true
}
if [ "${1:-}" = down ]; then down; exit 0; fi
DATA=$(cd "$1" && pwd); ICE=$(cd "$2" && pwd)
down

front() {  # name protocol port source [extra args]
  local name=$1 proto=$2 port=$3 src=$4; shift 4
  python -m lakehouse_testbed.frontends.serve "$proto" --source "$src" --port "$port" --threads 4 "$@" >"$RUN/$name.log" 2>&1 &
  echo $! >"$RUN/$name.pid"
}
front fs-parquet flightsql 32001 "parquet:$DATA"     --password "$PW"
front fs-catalog flightsql 32002 d2_sources:catalog  --password "$PW"
front fs-keys    flightsql 32003 d2_sources:keys     --password "$PW"
front fs-iceberg flightsql 32004 "iceberg:$ICE"      --password "$PW"
front qk-parquet quack     32011 "parquet:$DATA"     --token "$TOK" --select-only
front qk-catalog quack     32012 d2_sources:catalog  --token "$TOK" --select-only

docker run -d --name d2-gizmosql --network host -v "$DATA:$DATA:ro" --entrypoint gizmosql_server \
  gizmodata/gizmosql:latest -R 31337 -U testbed -P "$PW" -I "SET threads = 4; SET TimeZone = 'UTC';
  CREATE VIEW telemetry AS SELECT * FROM read_parquet('$DATA/telemetry/*/*.parquet');
  CREATE VIEW dictionary AS SELECT * FROM read_parquet('$DATA/dictionary.parquet')
    QUALIFY row_number() OVER (PARTITION BY channel_id ORDER BY dict_version DESC) = 1;
  CREATE VIEW contact_plan AS SELECT * FROM read_parquet('$DATA/contact_plan.parquet');" >/dev/null

# The emulated lab link: the round-1/2 convention (100 Mbit/s, 2 ms RTT), applied between client and server.
# Latency per connection comes from toxiproxy. Bandwidth must be shared: toxiproxy's bandwidth toxic is per TCP
# connection, and DuckDB's parallel range reads over 4+ connections got 266 Mbit/s through a "100 Mbit/s" toxic in
# the first D2 attempt. So bandwidth is one htb class per direction on lo for all link ports (needs root and tc).
command -v toxiproxy-server >/dev/null || { echo "toxiproxy-server not found (go install github.com/Shopify/toxiproxy/v2/cmd/server@v2.12.0)"; exit 1; }
curl -sf localhost:8474/version >/dev/null || { toxiproxy-server -host 127.0.0.1 -port 8474 >"$RUN/toxiproxy.log" 2>&1 & echo $! >"$RUN/toxiproxy.pid"; sleep 1; }
link() {  # name listen upstream
  curl -sf -X DELETE "localhost:8474/proxies/$1" >/dev/null || true
  curl -sf -X POST localhost:8474/proxies -d "{\"name\":\"$1\",\"listen\":\"127.0.0.1:$2\",\"upstream\":\"127.0.0.1:$3\"}" >/dev/null
  for dir in upstream downstream; do
    curl -sf -X POST "localhost:8474/proxies/$1/toxics" -d "{\"name\":\"lat_$dir\",\"type\":\"latency\",\"stream\":\"$dir\",\"attributes\":{\"latency\":1,\"jitter\":0}}" >/dev/null
  done
}
LINK_PORTS="14003 15433 18080 18100 60051 41337 42001 42002 42003 42004 42011 42012"
sudo tc qdisc del dev lo root 2>/dev/null || true
sudo tc qdisc add dev lo root handle 1: htb default 99
sudo tc class add dev lo parent 1: classid 1:99 htb rate 100gbit
sudo tc class add dev lo parent 1: classid 1:10 htb rate 100mbit ceil 100mbit     # client -> server
sudo tc class add dev lo parent 1: classid 1:20 htb rate 100mbit ceil 100mbit     # server -> client
for p in $LINK_PORTS; do
  sudo tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip dport "$p" 0xffff flowid 1:10
  sudo tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip sport "$p" 0xffff flowid 1:20
done
for p in 32001 32002 32003 32004 32011 32012; do link "f$p" $((p + 10000)) $p; done
link gizmosql 41337 31337
link greptime 14003 4003
link arc 18100 8100
link arcflight 60051 50051
link apache 18080 8080
link pg 15433 5433

for n in fs-parquet fs-catalog fs-keys fs-iceberg qk-parquet qk-catalog; do
  for _ in $(seq 1 60); do grep -q READY "$RUN/$n.log" 2>/dev/null && break; sleep 1; done
  grep -q READY "$RUN/$n.log" || { echo "$n did not start:"; tail -5 "$RUN/$n.log"; exit 1; }
done
echo "D2 fronts up; logs and pids in $RUN"
