#!/usr/bin/env bash
# Telemetry lakehouse driver.   ./lake.sh up | d0-up | status | test | logs [service] | down | reset
# Needs Docker with Compose v2 and about 4 GB of free memory for Docker.
set -euo pipefail
cd "$(dirname "$0")"
DC="docker compose"

urls() {
  cat <<TXT

  Telemetry lakehouse is up (all data is synthetic):

    Start page + Open MCT   http://localhost:8080/          displays: http://localhost:8080/openmct/
    JupyterLab              http://localhost:8888/          open 01-quickstart.ipynb
    marimo                  http://localhost:2718/          open explore.py
    Dagster                 http://localhost:3000/          dbt assets, schedules, run logs
    MCP server              http://localhost:8000/mcp       claude mcp add --transport http lake http://localhost:8000/mcp
    PostgreSQL catalog      localhost:5433  (lake_reader / reader-demo, database lake)
    S3 (through Apache)     http://localhost:8080/lake/     key rootkey / rootsecret123

  ./lake.sh status   day states and live lag      ./lake.sh test   end-to-end checks
  ./lake.sh down     stop (data kept)             ./lake.sh reset  stop and delete all data
TXT
}

wait_init() {
  echo "Loading ${HISTORY_DAYS:-7} days of history and building the first dbt models (a few minutes the first time)..."
  $DC logs -f --no-log-prefix init &
  LOGPID=$!
  while true; do
    st=$($DC ps -a init --format '{{.State}} {{.ExitCode}}' 2>/dev/null || true)
    case "$st" in
      "exited 0") break ;;
      exited*) kill $LOGPID 2>/dev/null || true; echo "init failed ($st); see: ./lake.sh logs init"; exit 1 ;;
    esac
    sleep 3
  done
  kill $LOGPID 2>/dev/null || true
  # the second mission database (command log); idempotent, so volumes created before it existed get it too
  $DC exec -T postgres psql -q -U postgres -f /docker-entrypoint-initdb.d/20-mission-ops.sql >/dev/null
  echo -n "Waiting for the services"
  for _ in $(seq 1 100); do
    if curl -sf http://localhost:8080/live/v1/status >/dev/null && curl -sf http://localhost:8080/api/v1/stats >/dev/null \
       && curl -s -o /dev/null http://localhost:3000/ && curl -s -o /dev/null http://localhost:8888/; then
      echo " ok"; return 0
    fi
    echo -n "."; sleep 3
  done
  echo; echo "Some services are still starting; check ./lake.sh logs"
}

case "${1:-}" in
  up)
    if [ "${LAKE_NO_BUILD:-}" = 1 ]; then $DC up -d; else $DC up -d --build; fi
    wait_init; urls ;;
  d0-up)
    # The stack as the lakehouse-testbed baseline (D0, docs/testbed.md): no simulated history, no simulator, no Dagster.
    # The testbed adapter loads the testbed's dataset through lakectl's close-day path instead.
    D0="postgres versity kafka apache init lakectl live-edge tile-service jupyter lake-mcp"
    if [ "${LAKE_NO_BUILD:-}" = 1 ]; then HISTORY_DAYS=0 $DC up -d $D0; else HISTORY_DAYS=0 $DC up -d --build $D0; fi
    for _ in $(seq 1 200); do
      st=$($DC ps -a init --format '{{.State}} {{.ExitCode}}' 2>/dev/null || true)
      case "$st" in
        "exited 0") echo "D0 stack up (empty lake). Load a dataset with the testbed adapter."; exit 0 ;;
        exited*) echo "init failed ($st); see: ./lake.sh logs init"; exit 1 ;;
      esac
      sleep 3
    done
    echo "init still running; see ./lake.sh logs init"; exit 1 ;;
  status)
    $DC exec -T lakectl python -m lakectl status
    curl -s http://localhost:8080/live/v1/status; echo ;;
  test)
    $DC exec -T jupyter python /opt/lake/lake/smoke.py ;;
  logs)
    shift; $DC logs -f --tail 100 "$@" ;;
  down)
    $DC down; echo "Data kept in Docker volumes; ./lake.sh up resumes (missed days are loaded as closed days)." ;;
  reset)
    $DC down -v --remove-orphans; rm -rf pipelines/target pipelines/logs; echo "All data deleted." ;;
  *)
    echo "usage: $0 up|d0-up|status|test|logs [service]|down|reset"; exit 1 ;;
esac
