"""End-to-end checks of the running example lakehouse (./lake.sh test). Runs inside the jupyter container."""
import datetime as dt
import json
import os
import subprocess
import sys
import time
import urllib.request

import lakekit
from lakecore import config

results = []
APACHE = "http://apache:8080"


def check(name, fn):
    t = time.time()
    try:
        detail = fn()
        results.append((True, name, detail))
    except Exception as e:  # noqa: BLE001
        results.append((False, name, f"{type(e).__name__}: {(str(e).splitlines() or [''])[0][:200]}"))
    print(("PASS " if results[-1][0] else "FAIL ") + f"{name}: {results[-1][2]}  ({time.time() - t:.1f}s)", flush=True)


def get(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status, dict(r.headers), r.read()


con = lakekit.connect()
today = dt.datetime.now(dt.timezone.utc).date()


def history():
    days = con.execute("SELECT count(*), min(day), max(day) FROM lake.ops.day_state WHERE state = 'verified'").fetchall()[0]
    assert days[0] >= config.HISTORY_DAYS, days
    return f"{days[0]} verified closed days {days[1]} .. {days[2]}"


def static_key_read():
    d = today - dt.timedelta(days=2)
    n = con.execute(f"SELECT count(*) FROM telem(1, TIMESTAMP '{d} 06:00', TIMESTAMP '{d} 12:00')").fetchall()[0][0]
    assert n == 21600, n
    return f"telem(PWR_BUS_V) 6 h of a closed day from its static key: {n} rows"


def live_path():
    for _ in range(40):
        lakekit.refresh(con)
        r = con.execute("SELECT count(*), max(scet) FROM chan(['PWR_BUS_V'], now() - INTERVAL 10 MINUTE, now())").fetchall()[0]
        if r[0] > 0:
            lag = (dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) - r[1]).total_seconds()
            assert lag < 180, f"lake {lag:.0f}s behind"
            return f"Kafka -> lakectl -> live batch -> chan(): newest row {lag:.0f}s old"
        time.sleep(5)
    raise AssertionError("no live rows in the last 10 minutes")


def catalog_vs_keys():
    d = today - dt.timedelta(days=1)
    a = con.execute(f"SELECT count(*) FROM lake.tlm.telemetry WHERE scet >= '{d}' AND scet < '{d}'::DATE + 1").fetchall()[0][0]
    b = con.execute(f"SELECT count(*) FROM chan(list(SELECT name FROM channels), '{d}', '{d}'::DATE + 1)".replace(
        "list(SELECT name FROM channels)", str([r[0] for r in con.execute('SELECT name FROM channels').fetchall()]))).fetchall()[0][0]
    assert a == b, (a, b)
    return f"catalog and static keys agree for {d}: {a:,} rows"


def dbt_outputs():
    out = {}
    for t in ["derived.bus_power", "derived.alarms", "detect.det_threshold", "detect.det_outlier", "detect.det_trend_mk",
              "reports.pass_summary", "ref.derived_channels"]:
        out[t] = con.execute(f"SELECT count(*) FROM lake.{t}").fetchall()[0][0]
        assert out[t] > 0, t
    return ", ".join(f"{k}={v}" for k, v in out.items())


def reader_cannot_write():
    import duckdb
    c = duckdb.connect()
    c.execute("LOAD postgres_scanner")
    c.execute(f"ATTACH '{config.READER_DSN}' AS pg (TYPE postgres)")
    try:
        c.execute("CREATE TABLE pg.public.x AS SELECT 1").fetchall()
    except Exception as e:  # noqa: BLE001
        return f"lake_reader refused by PostgreSQL: {str(e).splitlines()[0][:80]}"
    raise AssertionError("lake_reader could create a table")


def tiles_cached():
    d = today - dt.timedelta(days=2)
    idx = int(dt.datetime(d.year, d.month, d.day, 6, tzinfo=dt.timezone.utc).timestamp() * 1000) // 1_000_000
    url = f"{APACHE}/api/v1/tile/PWR_BUS_V/1s/{idx}.arrow"
    s1, h1, b1 = get(url)
    s2, h2, b2 = get(url)
    assert s1 == 200 and b1 == b2
    assert "HIT" in h2.get("X-Cache", ""), h2.get("X-Cache")
    return f"closed tile {len(b1):,} bytes; second request X-Cache: {h2.get('X-Cache')}"


def rollup_tile():
    idx = int(time.time() * 1000) // 3_600_000_000
    s, h, b = get(f"{APACHE}/api/v1/tile/BATT_TEMP/1h/{idx}.arrow")
    import pyarrow.ipc as ipc
    t = ipc.open_stream(b).read_all()
    assert t.num_rows > 0
    return f"1 h tile spanning the closed days and today: {t.num_rows} buckets"


def live_edge():
    s, h, b = get(f"{APACHE}/live/v1/status")
    st = json.loads(b)
    assert st["channels"] >= 160 and st["lag_s"] < 15, st
    req = urllib.request.Request(f"{APACHE}/live/v1/stream")
    with urllib.request.urlopen(req, timeout=10) as r:
        got = b""
        t = time.time()
        while b"event: points" not in got and time.time() - t < 8:
            got += r.read1(4096)
    assert b"event: points" in got
    return f"{st['channels']} channels, {st['points_in_ring']:,} points in the ring, lag {st['lag_s']} s; SSE delivers points"


def web_pages():
    out = []
    for name, url, needle in [("start page", f"{APACHE}/", b"Example telemetry lakehouse"),
                              ("Open MCT", f"{APACHE}/openmct/", b"LakePlugin"),
                              ("openmct.js", f"{APACHE}/openmct/dist/openmct.js", b""),
                              ("arrow", f"{APACHE}/openmct/vendor/Arrow.es2015.min.js", b""),
                              ("dictionary", f"{APACHE}/api/v1/dictionary", b"PWR_BUS_V"),
                              ("JupyterLab", "http://jupyter:8888/lab", b"JupyterLab"),
                              ("marimo", "http://marimo:2718/", b"marimo"),
                              ("Dagster", "http://dagster:3000/", b"")]:
        s, h, b = get(url)
        assert s == 200 and needle in b, name
        out.append(name)
    return "200 OK: " + ", ".join(out)


def mcp_tools():
    import asyncio
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    async def run():
        async with streamable_http_client("http://lake-mcp:8000/mcp") as streams:
            r, w = streams[0], streams[1]
            async with ClientSession(r, w) as s:
                await s.initialize()
                tools = [t.name for t in (await s.list_tools()).tools]
                res = await s.call_tool("search_channels", {"text": "battery"})
                bad = await s.call_tool("query", {"sql": "SELECT * FROM read_csv('/etc/passwd')"})
                rules = await s.get_prompt("lakekit_rules")
                return tools, res, bad, rules
    tools, res, bad, rules = asyncio.run(run())
    assert "read_channel" in tools and not res.is_error and bad.is_error
    assert "lakekit" in rules.messages[0].content.text
    return f"{len(tools)} tools; search_channels ok; local file read refused; lakekit_rules prompt served"


def python_channels():
    import lakekit.derive as ld
    from channels.batt_temp_rate import batt_temp_rate
    from channels.batt_warming import batt_warming
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "channels"], cwd="/opt/lake", capture_output=True, text=True)
    assert r.returncode == 0, r.stdout.strip().splitlines()[-1]
    d = today - dt.timedelta(days=2)
    prod = ld.compare(con, batt_temp_rate, d, d + dt.timedelta(days=1), relation="lake.derived.batt_temp_rate")
    assert prod["unmatched"] == 0 and prod["max_abs_diff"] < 1e-9, prod
    ok, log = ld.build_dev(batt_warming)
    assert ok, log.splitlines()[-1]
    dev = ld.compare(lakekit.connect(write=True), batt_warming, d, d + dt.timedelta(days=1))
    assert dev["unmatched"] == 0 and dev["max_abs_diff"] == 0, dev
    cur = con.cursor().execute(f"SELECT count(*) FROM chan(['BATT_TEMP'], '{d}', '{d}'::DATE + 1)").fetchall()[0][0]
    assert cur == 86400, cur
    return (f"{r.stdout.strip().splitlines()[-1]}; BATT_TEMP_RATE production = preview ({prod['built_rows']:,} rows); "
            f"BATT_WARMING dev build into me = preview; chan() works on a cursor")


def notebooks():
    out = []
    for nb in ["01-quickstart.ipynb", "02-investigate-an-event.ipynb", "03-personal-lake.ipynb"]:
        r = subprocess.run(["jupyter", "nbconvert", "--to", "notebook", "--execute", "--stdout", f"/opt/lake/notebooks/{nb}"],
                           capture_output=True, text=True, timeout=600)
        assert r.returncode == 0, f"{nb}: {r.stderr.strip().splitlines()[-1] if r.stderr.strip() else r.returncode}"
        out.append(nb)
    mdir = "/opt/lake/notebooks/marimo"
    r = subprocess.run(["marimo", "check", "explore.py", "derive-a-channel.py", "battery-warming.py"], cwd=mdir,
                       capture_output=True, text=True)
    assert r.returncode == 0, f"marimo check: {(r.stdout + r.stderr).strip()[-200:]}"
    for nb in ["derive-a-channel.py", "battery-warming.py"]:     # as scripts: buttons stay unpressed, nothing is written
        r = subprocess.run([sys.executable, nb], cwd=mdir, capture_output=True, text=True, timeout=600)
        err = [x for x in r.stderr.splitlines() if "nanobind" not in x and "leaked" not in x]
        assert r.returncode == 0, f"{nb}: {err[-1] if err else r.returncode}"
        out.append(f"marimo/{nb}")
    return "executed without errors: " + ", ".join(out)


for name, fn in [("history loaded", history), ("static-key read", static_key_read), ("live path", live_path),
                 ("catalog = static keys", catalog_vs_keys), ("dbt outputs", dbt_outputs),
                 ("reader role is read-only", reader_cannot_write), ("tile cache", tiles_cached), ("rollup tile", rollup_tile),
                 ("live edge", live_edge), ("web UIs", web_pages), ("MCP server", mcp_tools),
                 ("Python derived channels", python_channels), ("notebooks", notebooks)]:
    if os.environ.get("SKIP_NOTEBOOKS") and name == "notebooks":
        continue
    check(name, fn)

ok = sum(r[0] for r in results)
print(f"\n{ok} of {len(results)} checks passed")
sys.exit(0 if ok == len(results) else 1)
