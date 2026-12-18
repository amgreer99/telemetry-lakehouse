#!/usr/bin/env bash
# Trino single node for D7 (SYNTHETIC DATA ONLY). up | down. Same shape as testbed/d3/trino.sh: joins the stack's
# network, localhost:8091, memory capped at 8 GB, image defaults otherwise. Catalogs: ice (Iceberg, reads through
# Apache) and icew (Iceberg, writes to Versity; D7 replay tests on their own tables only).
set -euo pipefail
cd "$(dirname "$0")"
case "${1:-}" in
  up)
    docker rm -f d7-trino >/dev/null 2>&1 || true
    docker run -d --name d7-trino --network telemetry-lakehouse_lab --memory 8g -p 127.0.0.1:8091:8080 \
      -v "$PWD/trino/catalog:/etc/trino/catalog:ro" ${TRINO_IMAGE:-trinodb/trino:484} >/dev/null
    for _ in $(seq 1 90); do
      if docker exec d7-trino trino --execute "SELECT 1" >/dev/null 2>&1; then echo "trino up"; exit 0; fi
      sleep 2
    done
    docker logs --tail 50 d7-trino; exit 1 ;;
  down) docker rm -f d7-trino >/dev/null; echo "trino removed" ;;
  *) echo "usage: $0 up|down"; exit 1 ;;
esac
