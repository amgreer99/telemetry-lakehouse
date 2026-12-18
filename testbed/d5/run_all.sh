#!/usr/bin/env bash
# Demo D5, cloud half: every stack from a clean host, one at a time, with its upgrade.   SYNTHETIC DATA ONLY.
set -uo pipefail
cd "$(dirname "$0")"
PY=${D5_PYTHON:-/home/user/venv-ctl/bin/python}
for s in ${@:-ours-ansible ours-compose arc greptimedb questdb kafka-kraft}; do
  "$PY" d5.py run --stack "$s" --profile cloud --upgrade --idle-s 60
done
