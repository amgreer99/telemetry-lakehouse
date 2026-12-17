"""Demo D2: trigger Arc compaction (hourly, then daily) on the D1 Arc stack and wait for it. SYNTHETIC DATA ONLY.

Run after the arc-http-arrow rounds, before d2-week-arc-compacted-*.toml. Uses the arc-read adapter's compact()."""
import json
import sys
import time

import requests

from lakehouse_testbed.adapters.arc_read import ArcRead
a=ArcRead(data_dir=sys.argv[1] if len(sys.argv) > 1 else "arc-data")
for tier in ("hourly","daily"):
    while True:
        try:
            print(tier, a.compact(tier), flush=True); break
        except Exception as e:
            print("retry", str(e)[:120], flush=True); time.sleep(30)
    for _ in range(240):
        st=requests.get("http://localhost:8100/api/v1/compaction/status").json()
        if not st["manager"].get("active_jobs"):
            break
        time.sleep(5)
    time.sleep(10)
    print(tier, "done", json.dumps(requests.get("http://localhost:8100/api/v1/compaction/status").json()["manager"]), a.stats(), flush=True)
