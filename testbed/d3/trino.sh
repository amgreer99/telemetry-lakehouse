#!/usr/bin/env bash
# Trino single node for the D3 reference (SYNTHETIC DATA ONLY). up | down. Joins the stack's Docker network so it reads
# the lake through Apache like every other reader. Listens on localhost:8090. Memory capped at 8 GB (the image default heap is 80 % of that). Image defaults otherwise.
set -euo pipefail
cd "$(dirname "$0")"
case "${1:-}" in
  up)
    docker rm -f d3-trino >/dev/null 2>&1 || true
    docker run -d --name d3-trino --network telemetry-lakehouse_lab --memory 8g -p 127.0.0.1:8090:8080 \
      -v "$PWD/trino/catalog:/etc/trino/catalog:ro" ${TRINO_IMAGE:-trinodb/trino:latest} >/dev/null
    for _ in $(seq 1 90); do
      if docker exec d3-trino trino --execute "SELECT 1" >/dev/null 2>&1; then echo "trino up"; exit 0; fi
      sleep 2
    done
    docker logs --tail 50 d3-trino; exit 1 ;;
  down) docker rm -f d3-trino >/dev/null; echo "trino removed" ;;
  *) echo "usage: $0 up|down"; exit 1 ;;
esac
