#!/usr/bin/env bash
# Two "releases" of this repository as the operator would fetch them (git clone / git pull stand-ins):
#   lake-r1.tgz  the working tree as it is
#   lake-r2.tgz  the same with Kafka 4.1.0 -> 4.1.1 in docker-compose.yml (the upgrade)
set -euo pipefail
OUT=$1
REPO=$(cd "$(dirname "$0")/../../../.." && pwd)
T=$(mktemp -d)
tar -C "$REPO" --exclude=.git --exclude=testbed/results --exclude=testbed/d5/results --exclude=data -czf "$OUT/lake-r1.tgz" .
mkdir -p "$T/r2" && tar -C "$T/r2" -xzf "$OUT/lake-r1.tgz"
sed -i 's#image: apache/kafka:4.1.0#image: apache/kafka:4.1.1#' "$T/r2/docker-compose.yml"
grep -q 'apache/kafka:4.1.1' "$T/r2/docker-compose.yml"
tar -C "$T/r2" -czf "$OUT/lake-r2.tgz" .
rm -rf "$T"
