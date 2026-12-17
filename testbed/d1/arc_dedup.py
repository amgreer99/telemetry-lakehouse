"""D1: when, if ever, does Arc remove duplicate rows?   SYNTHETIC DATA ONLY.

Arc deduplicates only in compaction, and only for files whose Parquet footer names tag columns (rows that share tags
and time collapse; internal/compaction/dedup.go). Line protocol writes tags; MessagePack columnar writes none. This
writes the testbed's `duplicates` delivery (1 % exact duplicates, 1 % resends) into Arc with each protocol, runs the
workload before and after one manual hourly compaction cycle, and records rows, files and checks.

Arc's hourly tier skips any hour partition holding a file younger than `hourly_min_age_hours`, and it enforces at
least 1 hour (internal/compaction/hourly.go), so the compaction phase must run at least an hour after the write.

    python testbed/d1/arc_dedup.py --phase write   --data data/tiny-s0 --out results/d1/arc_dedup.jsonl
    (wait at least 61 minutes)
    python testbed/d1/arc_dedup.py --phase compact --data data/tiny-s0 --out results/d1/arc_dedup.jsonl
"""
import argparse
import json
import os
import time

import pyarrow.parquet as pq


def checks(a, data_dir):
    from lakehouse_testbed.answers import compare, load_params
    from lakehouse_testbed.workload import QUERIES
    P = load_params(data_dir)
    ok = 0
    bad = {}
    for q in QUERIES:
        try:
            good, msg = compare(pq.read_table(os.path.join(data_dir, "answers", f"{q.id}.parquet")), a.run(q.id, P), q.keys)
        except Exception as e:
            good, msg = False, str(e)[:200]
        ok += good
        if not good:
            bad[q.id] = msg
    return ok, bad


def files(base):
    return sum(1 for r, _, fs in os.walk(base) for f in fs if f.endswith(".parquet"))


def main():
    from lakehouse_testbed import stream
    from lakehouse_testbed.adapters.arc import Arc
    from lakehouse_testbed.generate import load_manifest
    from lakehouse_testbed.model import Spacecraft
    from lakehouse_testbed.scale import Scale
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--arc-data", default="/home/user/arc-run/data/arc")
    ap.add_argument("--profile", default="duplicates")
    ap.add_argument("--phase", choices=["write", "compact"], required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    man = json.load(open(os.path.join(args.data, "manifest.json")))
    sc = Spacecraft(Scale.from_dict(load_manifest(args.data)["scale"]))
    for proto in ("msgpack", "lp"):
        db = f"dedup_{proto}"
        a = Arc(protocol=proto, database=db, data_dir=args.arc_data)
        base = os.path.join(args.arc_data, db, "tlm")
        count = lambda: a.sql("SELECT count(*) AS n FROM tlm").column("n")[0].as_py()
        res = dict(protocol=proto, profile=args.profile, phase=args.phase, expected_rows=man["rows"],
                   at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        if args.phase == "write":
            a.setup(args.data, man)
            sent = 0
            for ch in stream.deliveries(sc, args.profile):
                t = ch.table()
                a.ingest(t, {})
                sent += t.num_rows
            a._flush()
            res["sent_rows"] = sent
        else:
            stats = lambda: a.http.get(a.url + "/api/v1/compaction/stats", timeout=30).json()
            c0 = stats()["current_cycle_id"]
            t0 = time.time()
            a.compact("hourly")
            while time.time() - t0 < 1800:              # the trigger starts a cycle in the background
                time.sleep(2)
                st = stats()
                if st["current_cycle_id"] > c0 and not st["cycle_running"]:
                    break
            res.update(compaction_s=round(time.time() - t0, 1), last_cycle=st["last_cycle"])
        res.update(rows=count(), files=files(base))
        res["checks"], res["failing"] = checks(a, args.data)
        print(json.dumps(res))
        with open(args.out, "a") as f:
            f.write(json.dumps(res) + "\n")
        a.close()


if __name__ == "__main__":
    main()
