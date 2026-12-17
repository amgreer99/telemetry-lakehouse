"""Demo D2 swap test: one Flight SQL client, one address, four sources swapped behind it.   SYNTHETIC DATA ONLY.

The client below never changes: the same URI, the same credentials, the same ten workload queries as text. Between
passes the server behind that URI is restarted on another source: the testbed's Parquet files, our DuckLake catalog,
our static keys, and an Iceberg copy of the same data. Every pass is checked against the answer key.

    PYTHONPATH=lake python testbed/d2/swap_test.py data/week-s0 data/iceberg-week-s0 [--port 32099] [--out results/d2/swap.json]
"""
import argparse
import json
import os
import subprocess
import sys
import time
import warnings

import pyarrow.parquet as pq

from lakehouse_testbed.adapters.duckdb_parquet import render, sql_text
from lakehouse_testbed.answers import compare
from lakehouse_testbed.workload import QUERIES

ap = argparse.ArgumentParser()
ap.add_argument("data")
ap.add_argument("iceberg")
ap.add_argument("--port", type=int, default=32099)
ap.add_argument("--out", default="results/d2/swap.json")
a = ap.parse_args()
data, ice = os.path.abspath(a.data), os.path.abspath(a.iceberg)
P = json.load(open(os.path.join(data, "answers", "params.json")))
SOURCES = [("testbed Parquet files", f"parquet:{data}"), ("our DuckLake catalog", "d2_sources:catalog"),
           ("our static keys", "d2_sources:keys"), ("Iceberg copy (DuckDB iceberg extension)", f"iceberg:{ice}")]


# ---- the client: identical for every pass ------------------------------------------------------------------------
def client_pass():
    import adbc_driver_flightsql.dbapi as flightsql
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        conn = flightsql.connect(f"grpc://127.0.0.1:{a.port}",
                                 db_kwargs={"username": "testbed", "password": "testbed-password"})
    out = {}
    with conn.cursor() as cur:
        for q in QUERIES:
            t = time.perf_counter()
            cur.execute(render(sql_text(q.id), P))
            res = cur.fetch_arrow_table()
            el = time.perf_counter() - t
            ok, msg = compare(pq.read_table(os.path.join(data, "answers", f"{q.id}.parquet")), res, q.keys)
            out[q.id] = dict(ok=ok, seconds=round(el, 4), message=None if ok else msg)
    conn.close()
    return out
# -------------------------------------------------------------------------------------------------------------------


results = []
for label, src in SOURCES:
    p = subprocess.Popen([sys.executable, "-m", "lakehouse_testbed.frontends.serve", "flightsql", "--source", src,
                          "--port", str(a.port), "--threads", "4", "--password", "testbed-password"],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    t0 = time.perf_counter()
    for line in p.stdout:
        if line.strip() == "READY":
            break
    start_s = time.perf_counter() - t0
    try:
        client_pass()                                   # cold pass (server caches, OS page cache)
        r = client_pass()
    finally:
        p.terminate()
        p.wait(10)
    ok = sum(v["ok"] for v in r.values())
    results.append(dict(source=label, spec=src.replace(data, "<data>").replace(ice, "<iceberg>"), server_start_s=round(start_s, 2),
                        correct=ok, queries=r))
    print(f"{label:42s} {ok}/10 correct  server start {start_s:.2f}s  " +
          " ".join(f"{k}={v['seconds'] * 1000:.0f}ms" for k, v in r.items()), flush=True)

os.makedirs(os.path.dirname(a.out), exist_ok=True)
json.dump(dict(port=a.port, client="adbc_driver_flightsql, unchanged across passes", results=results),
          open(a.out, "w"), indent=1)
print("wrote", a.out)
