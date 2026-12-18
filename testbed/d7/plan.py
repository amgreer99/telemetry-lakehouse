"""Demo D7 (SYNTHETIC DATA ONLY): planning time only, per format and engine, for three query shapes on the week.

    PYTHONPATH=lake:testbed/d7 python testbed/d7/plan.py [reps] > testbed/results/<dir>/plan.jsonl

"Planning" is everything before the first data byte: catalog lookup, metadata or manifest reads, file pruning.
Measured as EXPLAIN (DuckDB, Trino), plan_files (PyIceberg) and create_physical_plan (DataFusion). Shapes: Q01 (one
channel, 6 h), Q04 (every channel up to an instant: all days up to it) and Q09 (whole week). Median of `reps` runs
after one warm-up, each in a session that is already open.
"""
import json
import statistics
import sys
import time


import d7_adapters as A
from lakehouse_testbed import answers

reps = int(sys.argv[1]) if len(sys.argv) > 1 else 7
P = answers.load_params("data/week-s0")
QS = ("Q01", "Q04", "Q09")


def med(f):
    f()
    xs = []
    for _ in range(reps):
        t = time.perf_counter()
        f()
        xs.append(time.perf_counter() - t)
    return round(statistics.median(xs) * 1000, 2)


def out(engine, q, ms, **kw):
    print(json.dumps(dict(engine=engine, qid=q, plan_ms=ms, **kw)), flush=True)


# DuckDB + DuckLake (the D0 reader through lakekit)
import testbed_adapter  # noqa: E402
dl = testbed_adapter.TelemetryLakehouse(read="catalog", threads=4)
dl.connect()
c = dl._reader()
for q in QS:
    sql = dl._sql(q, P)
    out("duckdb-ducklake", q, med(lambda: c.execute("EXPLAIN " + sql).fetchall()))

# DuckDB + Iceberg extension
ice = A.IcebergDuckDB(threads=4)
ice.connect()
for q in QS:
    sql = A._testbed_sql(q, P)
    out("duckdb-iceberg", q, med(lambda: ice.con.execute("EXPLAIN " + sql).fetchall()))

# PyIceberg planning (catalog lookup + manifests + pruning), the read itself excluded
py = A.IcebergPyIcebergDuckDB(threads=4)
import datetime as dt  # noqa: E402
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan, LessThanOrEqual  # noqa: E402


def ts(ms):
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).replace(tzinfo=None).isoformat()


for q in QS:
    flt = {"Q01": And(GreaterThanOrEqual("scet", ts(P["q01_t0_ms"])), LessThan("scet", ts(P["q01_t1_ms"]))),
           "Q04": LessThanOrEqual("scet", ts(P["q04_asof_ms"])), "Q09": None}[q]
    n = len(py._files("tlm.telemetry", flt))
    out("pyiceberg", q, med(lambda: (py._files("tlm.telemetry", flt), py._files("ref.dictionary"))), files=n)

# DataFusion + datafusion-ducklake: plan_s reported by the server (refresh binds the current snapshot each time)
df = A.DataFusionDuckLake(threads=4)
for q in QS:
    sql = A._port_sql("datafusion", q, P)
    xs = []
    for _ in range(reps + 1):
        r, _ = df.ask("EXPLAIN " + sql)
        xs.append(r["plan_s"] + r["exec_s"])
    out("datafusion-ducklake", q, round(statistics.median(xs[1:]) * 1000, 2))
df.close()

# Trino + Iceberg connector
tr = A.TrinoIceberg()
for q in QS:
    body = A._port_sql("trino", q, P)
    body = "\n".join(l for l in body.splitlines() if not l.startswith("--"))
    pre = ("WITH telemetry AS (SELECT channel_id, scet, ert, dn, eu FROM ice.tlm.telemetry), "
           "dictionary AS (SELECT * FROM ice.ref.dictionary), contact_plan AS (SELECT * FROM ice.ref.contact_plan) ")
    sql = pre + (", " + body.lstrip()[5:] if body.lstrip().upper().startswith("WITH ") else body)
    out("trino-iceberg", q, med(lambda: tr._q("EXPLAIN " + sql)))
