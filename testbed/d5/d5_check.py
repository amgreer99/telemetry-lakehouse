"""Demo D5: load a testbed dataset into a freshly deployed stack, run Q01-Q10 and check them.   SYNTHETIC DATA ONLY.

Runs on the controller inside the clean host's network namespace (d5.py starts it with nsenter), so every stack is
reached on the same localhost ports it would offer to a client on that host. Prints one JSON line.

    python d5_check.py --adapter greptimedb --kwargs '{"copy_root_host": "/home/user/data"}' --data DIR --out DIR
"""
import argparse
import json
import os
import sys
import time

import pyarrow.parquet as pq


def get_adapter(spec, kwargs):
    from lakehouse_testbed import adapters
    return adapters.get(spec, **kwargs)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--adapter", required=True)
    p.add_argument("--kwargs", default="{}")
    p.add_argument("--data", required=True)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    from lakehouse_testbed.answers import check_dir, load_params
    from lakehouse_testbed.generate import load_manifest
    from lakehouse_testbed.workload import QUERIES
    os.makedirs(a.out, exist_ok=True)
    man, P = load_manifest(a.data), load_params(a.data)
    out = dict(adapter=a.adapter, errors={})
    t0 = time.time()
    ad = get_adapter(a.adapter, json.loads(a.kwargs))
    ad.load(a.data, man)
    out["load_s"] = round(time.time() - t0, 2)
    q = {}
    for qq in QUERIES:
        t = time.time()
        try:
            res = ad.run(qq.id, P)
            pq.write_table(res, os.path.join(a.out, f"{qq.id}.parquet"))
            q[qq.id] = round(time.time() - t, 3)
        except Exception as e:  # a query the stack cannot answer is a failed check, not a crash
            out["errors"][qq.id] = f"{type(e).__name__}: {e}"[:300]
    ad.close()
    out["query_s"] = q
    res = check_dir(a.data, a.out, qids=[x for x in q])
    out["passed"] = sorted(qid for qid, ok, _ in res if ok)
    out["failed"] = sorted({qid for qid, ok, _ in res if not ok} | set(out["errors"]))
    out["fail_msgs"] = {qid: msg for qid, ok, msg in res if not ok}
    out["total_s"] = round(time.time() - t0, 2)
    print(json.dumps(out))


if __name__ == "__main__":
    sys.exit(main())
