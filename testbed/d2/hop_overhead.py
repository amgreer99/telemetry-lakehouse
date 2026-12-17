"""Demo D2: the fixed cost of one query through each interface, direct and over the emulated link.  SYNTHETIC DATA ONLY.

`SELECT 1` (no data) 30 times per interface after 5 warm-ups; median and p90 in ms. Needs testbed/d2/up.sh, GreptimeDB
and Arc running.      python testbed/d2/hop_overhead.py [--out results/d2/hop_overhead.json]
"""
import argparse
import json
import statistics
import time
import warnings

import pyarrow as pa


def flight(port):
    import adbc_driver_flightsql.dbapi as fs
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = fs.connect(f"grpc://127.0.0.1:{port}", db_kwargs={"username": "testbed", "password": "testbed-password"})

    def q():
        with c.cursor() as cur:
            cur.execute("SELECT 1 AS x")
            cur.fetch_arrow_table()
    return q


def quack(port):
    import duckdb
    c = duckdb.connect()
    c.execute("LOAD quack")
    c.execute(f"ATTACH 'quack:127.0.0.1:{port}' AS srv (TOKEN 'testbed-quack-token')")
    return lambda: c.sql("FROM srv.query('SELECT 1 AS x')").fetchall()


def pg(port):
    import adbc_driver_postgresql.dbapi as p
    c = p.connect(f"postgresql://127.0.0.1:{port}/testbed")

    def q():
        with c.cursor() as cur:
            cur.execute("SELECT 1 AS x")
            cur.fetch_arrow_table()
    return q


def arc(port):
    import requests
    s = requests.Session()

    def q():
        r = s.post(f"http://127.0.0.1:{port}/api/v1/query/arrow", json={"sql": "SELECT 1 AS x"},
                   headers={"x-arc-database": "testbed"})
        r.raise_for_status()
        pa.ipc.open_stream(r.content).read_all()
    return q


def inproc():
    import duckdb
    c = duckdb.connect()
    return lambda: c.sql("SELECT 1 AS x").fetchall()


ap = argparse.ArgumentParser()
ap.add_argument("--out", default="results/d2/hop_overhead.json")
a = ap.parse_args()
cases = [("in-process DuckDB (no hop)", inproc, None, None),
         ("Flight SQL, testbed front", flight, 32001, 42001),
         ("Flight SQL, GizmoSQL", flight, 31337, 41337),
         ("Quack", quack, 32011, 42011),
         ("PostgreSQL wire, GreptimeDB", pg, 4003, 14003),
         ("HTTP Arrow, Arc", arc, 8100, 18100)]
out = []
for name, fn, direct, link in cases:
    for where, port in (("direct", direct), ("link", link)):
        if port is None and fn is not inproc:
            continue
        if fn is inproc and where == "link":
            continue
        q = fn() if port is None else fn(port)
        for _ in range(5):
            q()
        ts = []
        for _ in range(30):
            t = time.perf_counter()
            q()
            ts.append((time.perf_counter() - t) * 1000)
        ts.sort()
        r = dict(interface=name, path=where, median_ms=round(statistics.median(ts), 2), p90_ms=round(ts[26], 2))
        out.append(r)
        print(r)
json.dump(out, open(a.out, "w"), indent=1)
