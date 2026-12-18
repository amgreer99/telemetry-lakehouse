#!/usr/bin/env bash
# Build d6/duckdb-otlp:0.10.0 from the v0.10.0 release tarball (checked against the release's SHA256SUMS) plus the
# DuckDB 2.0.0 extensions it loads, taken from their PyPI wheels. Used because this sandbox cannot reach
# extensions.duckdb.org or ghcr.io's blob host; elsewhere `docker pull ghcr.io/smithclay/duckdb-otlp:v0.10.0` is simpler.
set -euo pipefail
V=v0.10.0
cd "$(dirname "$0")/duckdb-otlp"
W=$(mktemp -d)
base=https://github.com/smithclay/duckdb-otlp/releases/download/$V
curl -fsSL -o "$W/t.tgz" "$base/duckdb-otlp-$V-linux-amd64.tar.gz"
curl -fsSL -o "$W/SHA256SUMS" "$base/SHA256SUMS"
want=$(grep "duckdb-otlp-$V-linux-amd64.tar.gz" "$W/SHA256SUMS" | cut -d' ' -f1)
echo "$want  $W/t.tgz" | sha256sum -c -
tar -xzf "$W/t.tgz" -C .
pip download -q --no-deps -d "$W/whl" duckdb-extension-ducklake==2.0.0 duckdb-extension-postgres-scanner==2.0.0 \
    duckdb-extension-httpfs==2.0.0 duckdb-extension-quack==2.0.0
mkdir -p ext
for w in "$W"/whl/*.whl; do unzip -q -o "$w" '*/extensions/v2.0.0/*.duckdb_extension' -d "$W/x"; done
cp "$W"/x/*/extensions/v2.0.0/*.duckdb_extension ext/
docker build -t d6/duckdb-otlp:0.10.0 .
rm -rf "$W"
