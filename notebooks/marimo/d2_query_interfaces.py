import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell
def _():
    import json
    import os
    import time
    import warnings

    import altair as alt
    import marimo as mo
    import pyarrow as pa
    import pyarrow.parquet as pq

    from lakehouse_testbed.adapters.duckdb_parquet import render
    from lakehouse_testbed.adapters.remote import dialect_sql
    from lakehouse_testbed.answers import compare
    from lakehouse_testbed.workload import QUERIES
    return QUERIES, alt, compare, dialect_sql, json, mo, os, pa, pq, render, time, warnings


@app.cell
def _(mo):
    mo.md("""
    # Demo D2: one notebook, many query interfaces

    **Synthetic data only.** The same ten testbed queries (Q01-Q10) against every way of reaching the week-tier
    dataset that demo D2 compares. Each backend below is a few lines of standard client code; the only other thing
    that differs per backend is the SQL dialect (`workload/sql/<dialect>/` in lakehouse-testbed). Every result is
    checked against the testbed's answer key before its time is shown.

    Needs the D0 stack with the week tier loaded, `testbed/d2/up.sh`, and GreptimeDB and Arc running
    (docs/testbed-d2.md). Set `D2_LINK=1` before starting marimo to go through the emulated lab link
    (100 Mbit/s, 2 ms RTT) instead of straight to each server.
    """)
    return


@app.cell
def _(os):
    DATA = os.environ.get("D2_DATA", "data/week-s0")
    LINK = os.environ.get("D2_LINK") == "1"
    off = 10000 if LINK else 0
    PW = os.environ.get("D2_PASSWORD", "testbed-password")
    TOKEN = os.environ.get("D2_QUACK_TOKEN", "testbed-quack-token")
    return DATA, LINK, PW, TOKEN, off


@app.cell
def _(PW, TOKEN, off, pa, warnings):
    # ---- the client code, one function per protocol --------------------------------------------------------------
    def inprocess(read):
        """Today's design (ADR 0014): DuckDB in this process reads the lake itself (catalog or static keys)."""
        from testbed_adapter import TelemetryLakehouse
        ad = TelemetryLakehouse(read=read)
        ad.connect()
        return lambda sql: ad._reader().sql(sql.replace("::TIMESTAMPTZ", "")).to_arrow_table()

    def quack(port):
        """DuckDB Quack: a local DuckDB attaches the server and ships each query whole."""
        import duckdb
        con = duckdb.connect()
        con.execute("LOAD quack")
        con.execute(f"ATTACH 'quack:127.0.0.1:{port + off}' AS srv (TOKEN '{TOKEN}')")
        return lambda sql: con.sql(f"FROM srv.query($q${sql}$q$)").to_arrow_table()

    def flightsql(port, auth=True, headers=None, rewrite=None):
        """Arrow Flight SQL through ADBC: the same code for any Flight SQL server.

        Arc (unreleased main) needs no password here, a database call header, and its measurement CTEs (rewrite)."""
        import adbc_driver_flightsql.dbapi as flightsql_dbapi
        kw = {"username": "testbed", "password": PW} if auth else {}
        kw.update({f"adbc.flight.sql.rpc.call_header.{k}": v for k, v in (headers or {}).items()})
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            conn = flightsql_dbapi.connect(f"grpc://127.0.0.1:{port + off}", db_kwargs=kw)

        def q(sql):
            sql = rewrite(sql) if rewrite else sql
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetch_arrow_table()
        return q

    def pgwire(port, db):
        """PostgreSQL wire protocol through ADBC (GreptimeDB here)."""
        import adbc_driver_postgresql.dbapi as pg
        conn = pg.connect(f"postgresql://127.0.0.1:{port + off}/{db}")

        def q(sql):
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetch_arrow_table()
        return q

    def arc_cte(http_port):
        """Wrap reference SQL in the CTEs that map Arc's measurements to the testbed schema."""
        from lakehouse_testbed.adapters.arc_read import ArcRead
        prefix = ArcRead(url=f"http://127.0.0.1:{http_port}")._prefix()   # schema lookup, not timed

        def wrap(sql):
            body = "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")).lstrip()
            return "WITH " + prefix + (", " + body[4:] if body[:4].upper() == "WITH" else "\n" + body)
        return wrap

    def arc_http(port):
        """Arc's own HTTP API, Arrow IPC response (release 26.09.4 has no Flight SQL listener)."""
        import requests
        wrap = arc_cte(port)
        s = requests.Session()

        def q(sql):
            body = wrap(sql)
            r = s.post(f"http://127.0.0.1:{port + off}/api/v1/query/arrow", json={"sql": body},
                       headers={"x-arc-database": "testbed"}, timeout=600)
            r.raise_for_status()
            return pa.ipc.open_stream(r.content).read_all()
        return q
    return arc_cte, arc_http, flightsql, inprocess, pgwire, quack


@app.cell
def _(arc_cte, arc_http, flightsql, inprocess, pgwire, quack):
    # name -> (how to connect, SQL dialect directory or None for the reference SQL)
    BACKENDS = {
        "in-process DuckDB, our catalog": (lambda: inprocess("catalog"), None),
        "in-process DuckDB, our static keys": (lambda: inprocess("keys"), None),
        "Quack -> testbed Parquet": (lambda: quack(32011), None),
        "Quack -> our catalog": (lambda: quack(32012), None),
        "Flight SQL front -> testbed Parquet": (lambda: flightsql(32001), None),
        "Flight SQL front -> our catalog": (lambda: flightsql(32002), None),
        "Flight SQL front -> our static keys": (lambda: flightsql(32003), None),
        "Flight SQL front -> Iceberg copy": (lambda: flightsql(32004), None),
        "Flight SQL, GizmoSQL -> testbed Parquet": (lambda: flightsql(31337), None),
        "PostgreSQL wire, GreptimeDB": (lambda: pgwire(4003, "testbed"), "greptimedb"),
        "Arc HTTP Arrow": (lambda: arc_http(8100), None),
        "Flight SQL, Arc (unreleased main)": (lambda: flightsql(50051, auth=False, headers={"x-arc-database": "testbed"},
                                                                rewrite=arc_cte(8200)), None),
    }
    return (BACKENDS,)


@app.cell
def _(BACKENDS, QUERIES, mo):
    pick_b = mo.ui.multiselect(options=list(BACKENDS), value=list(BACKENDS)[:6], label="Backends")
    pick_q = mo.ui.multiselect(options=[q.id for q in QUERIES], value=["Q01", "Q03", "Q05"], label="Queries")
    runs = mo.ui.slider(1, 5, value=3, label="Warm runs")
    go = mo.ui.run_button(label="Run")
    mo.vstack([mo.hstack([pick_b, pick_q]), mo.hstack([runs, go])])
    return go, pick_b, pick_q, runs


@app.cell
def _(BACKENDS, DATA, LINK, QUERIES, compare, dialect_sql, go, json, mo, os, pick_b, pick_q, pq, render, runs, time):
    mo.stop(not go.value, mo.md("_Pick backends and queries, then Run._"))
    P = json.load(open(os.path.join(DATA, "answers", "params.json")))
    keys = {q.id: q.keys for q in QUERIES}
    rows = []
    for b in pick_b.value:
        connect, dialect = BACKENDS[b]
        t = time.perf_counter()
        try:
            query = connect()
        except Exception as e:
            rows.append(dict(backend=b, query="connect", ms=None, correct=False, note=str(e)[:120]))
            continue
        rows.append(dict(backend=b, query="connect", ms=round((time.perf_counter() - t) * 1000, 1), correct=True, note=""))
        for qid in pick_q.value:
            sql = render(dialect_sql(qid, dialect), P)
            times, ok, note = [], False, ""
            for r in range(runs.value + 1):                    # run 0 is the cold run, not shown
                t = time.perf_counter()
                try:
                    res = query(sql)
                    el = time.perf_counter() - t
                    ok, msg = compare(pq.read_table(os.path.join(DATA, "answers", f"{qid}.parquet")), res, keys[qid])
                    note = "" if ok else msg[:120]
                except Exception as e:
                    el, ok, note = None, False, str(e)[:120]
                if r and el is not None:
                    times.append(el)
            times.sort()
            rows.append(dict(backend=b, query=qid, ms=round(times[len(times) // 2] * 1000, 1) if ok and times else None,
                             correct=ok, note=note))
    mo.vstack([mo.md(f"Median warm time, {'over the emulated link' if LINK else 'direct'}; "
                     "a time is shown only when the result matched the answer key."), mo.ui.table(rows)])
    return


@app.cell
def _(mo):
    mo.md("""
    ## Recorded rounds

    The numbers in docs/testbed-d2.md come from `testbed round` (fresh process per stack, 1 cold + 3 warm runs),
    not from this notebook. Their raw rows are in `testbed/results/` and are charted here.
    """)
    return


@app.cell
def _(alt, mo, os, pq):
    import glob as _glob
    _files = sorted(_glob.glob("testbed/results/*d2*/results.parquet")) + sorted(_glob.glob("results/d2/results.parquet"))
    if not _files:
        _out = mo.md("_No recorded D2 results found._")
    else:
        _t = pq.read_table(_files[0]).to_pandas()
        _q = _t[(_t.phase == "query") & (_t.run >= 1)]
        _bad = _q.groupby(["round", "stack", "query"]).correct.all().reset_index()
        _med = _q.groupby(["round", "stack", "query"]).seconds.median().reset_index().merge(_bad)
        _med = _med[_med.correct]
        _out = alt.Chart(_med).mark_bar().encode(
            x=alt.X("seconds:Q", scale=alt.Scale(type="log"), title="median warm seconds (log)"),
            y=alt.Y("stack:N", title=None), color=alt.Color("stack:N", legend=None),
            row=alt.Row("query:N"), column=alt.Column("round:N")).properties(width=320, height=160)
        _out = mo.vstack([mo.md(f"From `{os.path.relpath(_files[0])}`"), _out])
    _out
    return


if __name__ == "__main__":
    app.run()
