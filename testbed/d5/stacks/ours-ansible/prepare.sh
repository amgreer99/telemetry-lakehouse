#!/usr/bin/env bash
# The release tarball and the playbook, as an operator's lake-deploy checkout would have them.
set -euo pipefail
OUT=$1
REPO=$(cd "$(dirname "$0")/../../../.." && pwd)
tar -C "$REPO" --exclude=.git --exclude=testbed/results --exclude=testbed/d5/results --exclude=data -czf "$OUT/lake-r1.tgz" .
mkdir -p "$OUT/lake-deploy" && cp -r "$REPO/deploy/ansible/." "$OUT/lake-deploy/" && mv "$OUT/lake-r1.tgz" "$OUT/lake-deploy/"
