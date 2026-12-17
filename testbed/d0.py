"""Demo D0 driver: our stack through lakehouse-testbed's own `run` and `check`. SYNTHETIC DATA ONLY.

    PYTHONPATH=lake python testbed/d0.py --data data/day-s0 --out results/day-s0 --read catalog --runs 4

Registers lake/testbed_adapter.py with the testbed (until the harness takes "module:Class" adapters), loads the
dataset once (skipped when the same content_sha256 is already in the lake), then makes `--runs` passes over the ten
queries, checks every pass against the answer key, and writes summary.json.
Pass 1 is the cold pass (new reader connection, empty footer cache; opening the connection is timed separately as
connect_s); later passes reuse that connection (warm).
The OS page cache and the store are not flushed between passes.
A timing is reported only for a query whose result passed `testbed check` in that pass.
"""
import argparse, json, os, platform, statistics, sys, time

import pyarrow.parquet as pq
from lakehouse_testbed import __version__, adapters
from lakehouse_testbed.answers import check_dir, load_params
from lakehouse_testbed.generate import load_manifest
from lakehouse_testbed.workload import QUERIES

from testbed_adapter import dataset_id  # noqa: E402

adapters.ADAPTERS["telemetry-lakehouse"] = "testbed_adapter:TelemetryLakehouse"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--adapter", default="telemetry-lakehouse", help="also duckdb-parquet, the testbed's reference, for comparison")
    p.add_argument("--read", default="catalog", choices=["catalog", "keys"])
    p.add_argument("--runs", type=int, default=4)
    p.add_argument("--threads", type=int)
    p.add_argument("--reload", action="store_true")
    a = p.parse_args()
    man, P = load_manifest(a.data), load_params(a.data)
    kw = dict(read=a.read, reload=a.reload) if a.adapter == "telemetry-lakehouse" else {}
    ad = adapters.get(a.adapter, threads=a.threads, **kw)
    t = time.time()
    ad.load(a.data, man)
    load_s = time.time() - t
    load_info = getattr(ad, "load_info", {})
    print("load:", json.dumps({k: v for k, v in load_info.items() if k != "per_day"}) if load_info else f"{load_s:.3f}s")
    stats = ad.stats() if hasattr(ad, "stats") else {}
    if hasattr(ad, "connect"):
        ad.close()
        t = time.time()
        ad.connect()
        connect_s = time.time() - t
    else:
        connect_s = None
    passes = []
    for i in range(a.runs):
        out = os.path.join(a.out, f"{ad.name}", f"pass{i + 1}")
        os.makedirs(out, exist_ok=True)
        tim = {}
        for q in QUERIES:
            t = time.time()
            res = ad.run(q.id, P)
            tim[q.id] = time.time() - t
            pq.write_table(res, os.path.join(out, f"{q.id}.parquet"))
        chk = {qid: (ok, msg) for qid, ok, msg in check_dir(a.data, out)}
        passes.append(dict(timings=tim, check=chk))
        print(f"pass {i + 1}: " + "  ".join(f"{q}={'%.3f' % s if chk[q][0] else 'FAIL'}" for q, s in tim.items()))
    vu = ad.visible_until() if hasattr(ad, "visible_until") else None
    ad.close()
    summary = dict(adapter=ad.name, read=a.read, data=os.path.abspath(a.data), tier=man.get("tier"),
                   content_sha256=[f["content_sha256"] for f in man["files"] if f["path"].startswith("telemetry/")],
                   dataset_id=dataset_id(man), model_version=man["model_version"], testbed_version=__version__,
                   host=platform.node(), cpus=os.cpu_count(), at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   load=dict(load_info, wall_s=round(load_s, 3)), connect_s=connect_s and round(connect_s, 4), stats_after_load=stats, visible_until_ms=vu,
                   queries={})
    for q in QUERIES:
        oks = [p_["check"][q.id][0] for p_ in passes]
        ts = [p_["timings"][q.id] for p_ in passes]
        summary["queries"][q.id] = dict(
            name=q.name, passed_all=all(oks), check=passes[0]["check"][q.id][1],
            cold_s=round(ts[0], 4) if oks[0] else None,
            warm_median_s=round(statistics.median(ts[1:]), 4) if len(ts) > 1 and all(oks[1:]) else None)
    with open(os.path.join(a.out, ad.name, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    bad = [q for q, v in summary["queries"].items() if not v["passed_all"]]
    print(f"{10 - len(bad)}/10 queries match the answer key in every pass" + (f"; failing: {bad}" if bad else ""))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
