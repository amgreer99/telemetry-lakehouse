#!/usr/bin/env bash
# Build d7-df-ducklake (SYNTHETIC DATA ONLY). datafusion-ducklake 0.10.0 reads relative file paths only: our static
# keys are registered with absolute s3://lake/... paths, which it fetched as "s3:/lake/..." and every query failed.
# `PATCHED=0 ./build.sh` builds against the crates.io release unchanged to reproduce that; the default applies
# absolute-paths.patch (resolve an absolute s3://bucket/key to its key) to a v0.10.0 checkout under target/.
set -euo pipefail
cd "$(dirname "$0")"
if [ "${PATCHED:-1}" = 1 ]; then
  if [ ! -d target/dfdl ]; then
    git clone -q https://github.com/hotdata-dev/datafusion-ducklake target/dfdl
    git -C target/dfdl checkout -q v0.10.0
    git -C target/dfdl apply "$PWD/absolute-paths.patch"
  fi
  cargo build --release --config 'patch.crates-io.datafusion-ducklake.path="target/dfdl"'
else
  cargo build --release
fi
