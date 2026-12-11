"""Derived channels written once in Python (Narwhals, Polars syntax) and run unchanged three ways (docs/howto.md):

    run_local(ch, t=[...], X=[...])   a small Polars frame: unit tests and exercises, no lake
    preview(con, ch, t0, t1)          any span of the lake, executed by the in-process DuckDB (lazy, spills)
    a generated dbt Python model      all history, then each new arrival: incremental by day on loaded_at (D11)

A channel function takes a time-aligned frame (column `t` plus one column per input name; inputs after the first are
ASOF-aligned to the first within `tolerance_s`) and returns it with a `value` column. Keep `round()` out of channel
logic: Polars and DuckDB round halves differently.

    @channel("BATT_TEMP_RATE", units="degC/h", inputs=["BATT_TEMP"], lookback="30 minutes")
    def batt_temp_rate(f):
        return f.with_columns(value=((nw.col("BATT_TEMP") - nw.col("BATT_TEMP").shift(1800)) * 2).over(order_by="t"))

promote() writes the function, its tests and the dbt model into the repo; build_dev() builds it into your personal
lake; review and merge put it on the shared lake's schedule.
"""
import datetime as _datetime
import inspect
import os
import subprocess
import textwrap
from dataclasses import dataclass, field
from pathlib import Path

import narwhals as nw

REPO = Path(os.environ.get("LAKE_REPO", Path(__file__).resolve().parents[2]))
REGISTRY = {}


def _dt(s):
    return _datetime.datetime.fromisoformat(str(s)) if not isinstance(s, _datetime.datetime) else s


@dataclass
class Channel:
    name: str
    units: str
    inputs: list
    fn: object
    description: str = ""
    owner: str = ""
    tolerance_s: int = 2
    lookback: str = "0 minutes"     # history a stateful channel needs before its first output row
    tags: list = field(default_factory=list)

    @property
    def model(self):
        return self.fn.__name__

    def __call__(self, frame):
        return self.fn(frame).select("t", "value")


def channel(name, units, inputs, description="", owner="", tolerance_s=2, lookback="0 minutes"):
    """Register a derived channel. `inputs` are dictionary names; the function's docstring is the description."""
    def wrap(fn):
        ch = Channel(name, units, list(inputs), fn, description or inspect.getdoc(fn) or "",
                     owner or os.environ.get("LAKE_USER", "analyst1"), tolerance_s, lookback)
        REGISTRY[name] = ch
        return ch
    return wrap


# ---- the aligned input frame: the only SQL, owned by lakekit ------------------------------------------------------
def _aligned_sql(ch, src_for):
    """src_for(name) -> SQL yielding (t, value) for one input. ASOF on time only, then a CASE drops matches older than the
    tolerance (a tolerance inside the ASOF condition was 22x slower in round 6: 4.0 s against 0.18 s)."""
    first, rest = ch.inputs[0], ch.inputs[1:]
    sql = f'SELECT a0.t, a0.value AS "{first}"' + "".join(
        f', CASE WHEN a0.t - a{k}.t <= INTERVAL {ch.tolerance_s} SECOND THEN a{k}.value END AS "{n}"'
        for k, n in enumerate(rest, 1))
    sql += f" FROM ({src_for(first)}) a0"
    for k, n in enumerate(rest, 1):
        sql += f" ASOF LEFT JOIN ({src_for(n)}) a{k} ON a0.t >= a{k}.t"
    return sql


def inputs(con, ch, t0, t1):
    """The channel's input frame for [t0 - lookback, t1) through chan() (static keys, no catalog), as a lazy frame."""
    src = lambda n: (f"SELECT scet AS t, value FROM chan(['{n}'], TIMESTAMP '{_dt(t0)}' - INTERVAL '{ch.lookback}', "
                     f"TIMESTAMP '{_dt(t1)}')")
    return nw.from_native(con.sql(_aligned_sql(ch, src)))


def preview(con, ch, t0, t1):
    """Run the channel on [t0, t1) in DuckDB; return a Polars frame (t, value) for plots and checks."""
    out = ch(inputs(con, ch, t0, t1)).filter(nw.col("t") >= nw.lit(_dt(t0)))
    return out.sort("t").collect("polars").to_native()


def sql_of(con, ch, t0, t1):
    """The SQL DuckDB runs for a preview, for review."""
    return ch(inputs(con, ch, t0, t1)).to_native().sql_query()


def run_local(ch, **cols):
    """Run the channel on a small hand-made frame: run_local(ch, BATT_TEMP=[...]) (t defaults to 1 Hz from 2026-01-01)."""
    import polars as pl
    n = len(next(iter(v for k, v in cols.items() if k != "t")))
    cols.setdefault("t", [_datetime.datetime(2026, 1, 1) + _datetime.timedelta(seconds=s) for s in range(n)])
    return ch(nw.from_native(pl.DataFrame(cols).lazy())).collect().to_native()


# ---- dbt-duckdb Python model body ---------------------------------------------------------------------------------
TLM = "lake.tlm.telemetry"


def dbt_model(dbt, session, ch):
    """Incremental by day on the arrival watermark (D11): recompute every day whose inputs arrived since this model's
    newest src_loaded_at, plus the day after (a stateful channel reaches back by `lookback`)."""
    ids = {n: session.sql(f"SELECT channel_id FROM lake.ref.channels WHERE name = '{n}'").fetchall()[0][0] for n in ch.inputs}
    idl = ", ".join(str(i) for i in ids.values())
    if dbt.is_incremental:
        wm = f"(SELECT coalesce(max(src_loaded_at), TIMESTAMP '1900-01-01') FROM {dbt.this})"
        days = (f"SELECT DISTINCT d FROM (SELECT date_trunc('day', scet) d FROM {TLM} WHERE channel_id IN ({idl}) AND loaded_at > {wm} "
                f"UNION SELECT date_trunc('day', scet) + INTERVAL 1 DAY FROM {TLM} WHERE channel_id IN ({idl}) AND loaded_at > {wm})")
    else:
        days = f"SELECT DISTINCT date_trunc('day', scet) d FROM {TLM} WHERE channel_id IN ({idl})"
    session.execute(f"CREATE OR REPLACE TEMP TABLE _days AS {days}")
    lo, hi = session.sql("SELECT min(d), max(d) FROM _days").fetchall()[0]
    if lo is None:                                   # nothing new arrived: an empty result keeps the table as it is
        lo = hi = _datetime.datetime(1900, 1, 1)
    # literal bounds, so DuckDB prunes files and row groups (scalar subqueries here scanned every channel: minutes, not seconds)
    span = f"TIMESTAMP '{lo}'", f"TIMESTAMP '{hi}' + INTERVAL 1 DAY"
    src = lambda n: (f"SELECT scet AS t, eu AS value FROM {TLM} WHERE channel_id = {ids[n]} "
                     f"AND scet >= {span[0]} - INTERVAL '{ch.lookback}' - INTERVAL {ch.tolerance_s} SECOND AND scet < {span[1]}")
    out = ch(nw.from_native(session.sql(_aligned_sql(ch, src)))).to_native()
    arrived = session.sql(f"SELECT max(loaded_at) FROM {TLM} WHERE channel_id IN ({idl}) "
                          f"AND scet >= {span[0]} AND scet < {span[1]}").fetchall()[0][0]
    return out.query("o", f"""SELECT date_trunc('day', t) AS day, t AS scet, value::DOUBLE AS eu,
                                     TIMESTAMP '{arrived or "1900-01-01"}' AS src_loaded_at
                              FROM o WHERE date_trunc('day', t) IN (SELECT d FROM _days) AND value IS NOT NULL""")


# ---- notebook to repo ---------------------------------------------------------------------------------------------
def _source(fn):
    return textwrap.dedent(inspect.getsource(fn)).strip() + "\n"


def write_dbt_stub(ch, module):
    """Write pipelines/models/derived/<model>.py. dbt takes only literal config, so metadata is rendered from the
    decorator here; the logic stays in the imported channel module."""
    meta = {"channel": ch.name, "units": ch.units, "inputs": ch.inputs, "owner": ch.owner, "description": ch.description}
    path = REPO / "pipelines" / "models" / "derived" / f"{ch.model}.py"
    path.write_text(f'''# Generated by lakekit.derive from {module}.{ch.model}: edit the channel, not this file.
import lakekit.derive as ld
import {module}  # noqa: F401  (registers the channel)


def model(dbt, session):
    dbt.config(materialized="incremental", incremental_strategy="delete+insert", unique_key="day",
               tags=["derived_channel"], meta={meta!r})
    dbt.source("tlm", "telemetry")       # lineage edge for dbt docs and selectors
    return ld.dbt_model(dbt, session, ld.REGISTRY[{ch.name!r}])
''')
    return path


def promote(ch, tests=(), overwrite=False):
    """Write a notebook channel into the repo: channels/<model>.py, channels/tests/test_<model>.py (from the test
    functions given) and the dbt model. Then: build_dev(ch), review the diff, commit, open a merge request."""
    mod = REPO / "channels" / f"{ch.model}.py"
    if mod.exists() and not overwrite:
        raise FileExistsError(f"{mod} exists; pass overwrite=True or rename the function")
    mod.write_text(f'"""{ch.name}: {ch.description.splitlines()[0] if ch.description else ""}"""\n'
                   f"import narwhals as nw\n\nimport lakekit.derive as ld  # noqa: F401\nfrom lakekit.derive import channel  # noqa: F401\n\n\n"
                   f"{_source(ch.fn)}")
    written = [mod]
    if tests:
        t = REPO / "channels" / "tests" / f"test_{ch.model}.py"
        t.write_text(f'"""Unit tests for {ch.name}: small Polars frames with known answers, no lake."""\n'
                     f"import polars as pl  # noqa: F401\n\nimport lakekit.derive as ld  # noqa: F401\nfrom lakekit.derive import run_local  # noqa: F401\n"
                     f"from channels.{ch.model} import {ch.model}  # noqa: F401\n\n\n"
                     + "\n\n".join(_source(f) for f in tests))
        written.append(t)
    written.append(write_dbt_stub(ch, f"channels.{ch.model}"))
    return [str(p.relative_to(REPO)) for p in written]


def test(ch):
    """Run the channel's committed unit tests with pytest."""
    r = subprocess.run(["python", "-m", "pytest", "-q", f"channels/tests/test_{ch.model}.py"], cwd=REPO,
                       capture_output=True, text=True)
    return r.returncode == 0, (r.stdout + r.stderr).strip()


def build_dev(ch, full_refresh=False):
    """dbt build of the channel's model into your personal lake (target dev: shared lake read-only, output to `me`)."""
    cmd = ["dbt", "build", "-s", ch.model, "--target", "dev", "--profiles-dir", "."] + (["--full-refresh"] if full_refresh else [])
    r = subprocess.run(cmd, cwd=REPO / "pipelines", capture_output=True, text=True)
    return r.returncode == 0, (r.stdout + r.stderr).strip()


def compare(con, ch, t0, t1, relation=None):
    """Preview against a built table (default: your dev build, me.derived.<model>). Returns rows compared, max |diff|."""
    rel = relation or f"me.derived.{ch.model}"
    pv = preview(con, ch, t0, t1).drop_nulls()
    db = con.sql(f"SELECT scet AS t, eu AS value FROM {rel} WHERE scet >= '{_dt(t0)}' AND scet < '{_dt(t1)}'").pl()
    j = pv.join(db, on="t", how="full", suffix="_built")
    diff = (j["value"] - j["value_built"]).abs().max()
    return {"preview_rows": len(pv), "built_rows": len(db), "unmatched": j["value"].null_count() + j["value_built"].null_count(),
            "max_abs_diff": diff}
