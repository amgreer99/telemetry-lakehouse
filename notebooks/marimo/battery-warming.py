import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell
def _():
    import datetime as dt

    import altair as alt
    import marimo as mo
    import narwhals as nw

    import lakekit

    con = lakekit.connect(write=True)  # shared lake read-only, your personal lake as `me`
    lakekit.attach(con, "ops")  # the command log, a second mission database (PostgreSQL), read-only
    return alt, con, dt, lakekit, mo, nw


@app.cell
def _(mo):
    mo.md(r"""
    # Battery warming episodes: one investigation, across two databases

    This is the investigation from the Python-layer trade study, written for people who don't use SQL.
    The data is **synthetic**.

    1. Find the power channels and their limits.
    2. Resample battery temperature and heater state to 1-minute means over three closed days.
    3. Find episodes where the battery warms faster than a threshold for long enough.
    4. For each episode, find the ground stations in contact (`lake.ref.passes`), the battery-temperature alarms
       (`lake.derived.alarms`) and the commands sent (`ops.public.commands`, in another database).
    5. Save the result to your personal lake, and check it against the production channel `BATT_WARMING`.

    DuckDB runs each step next to the data. Only small results come into Python.
    """)
    return


@app.cell
def _(dt, mo):
    _today = dt.date.today()
    start = mo.ui.date(value=_today - dt.timedelta(days=4), stop=_today - dt.timedelta(days=1), label="First day")
    days = mo.ui.slider(1, 3, value=3, label="Days", show_value=True)
    slope_min = mo.ui.number(0.2, 3.0, step=0.1, value=1.0, label="Warming faster than (°C/h)")
    min_len = mo.ui.slider(5, 60, step=5, value=20, label="for at least (minutes)", show_value=True)
    mo.hstack([start, days, slope_min, min_len], justify="start")
    return days, min_len, slope_min, start


@app.cell
def _(days, dt, start):
    t0 = dt.datetime.combine(start.value, dt.time())
    t1 = t0 + dt.timedelta(days=days.value)
    return t0, t1


@app.cell
def _(mo):
    mo.md(r"""
    ## 1. Power channels and their limits
    """)
    return


@app.cell
def _(con, lakekit, nw):
    (lakekit.table(con, "channels").filter(nw.col("subsystem") == "PWR", nw.col("type") == "FLOAT")
     .sort("channel_id").select("name", "units", "warn_lo", "warn_hi", "crit_lo", "crit_hi", "description")
     .collect("polars").to_native())
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 2. One-minute means

    `lakekit.wide` reads the closed days from their static keys and resamples them in DuckDB: 259,200 raw rows per
    channel become 4,320 rows.
    """)
    return


@app.cell
def _(alt, con, lakekit, t0, t1):
    minutes = lakekit.wide(con, ["BATT_TEMP", "PWR_HTR_STATE"], t0, t1, every="1m")
    m_local = minutes.collect("polars").to_native()
    alt.Chart(m_local).mark_line(strokeWidth=1).encode(x=alt.X("t:T", title="UTC"), y=alt.Y("BATT_TEMP:Q", title="BATT_TEMP [°C]",
                                                                                           scale=alt.Scale(zero=False))
    ).properties(height=180, width=760)
    return (minutes,)


@app.cell
def _(mo):
    mo.md(r"""
    ## 3. Warming episodes

    The rate is the change over the trailing 30 minutes, times 2 to make it per hour. Narwhals on DuckDB has no regression
    slope, so the rate is a difference. A new episode starts each time the rate drops below the threshold, so a running
    count of the "not warming" minutes labels each episode.
    """)
    return


@app.cell
def _(min_len, minutes, nw, slope_min):
    def warming_episodes(m, slope, length):
        s = m.with_columns(rate=((nw.col("BATT_TEMP") - nw.col("BATT_TEMP").shift(30)) * 2).over(order_by="t"))
        s = s.with_columns(hot=nw.col("rate") > slope)
        s = s.with_columns(grp=nw.when(nw.col("hot")).then(0).otherwise(1).cum_sum().over(order_by="t"))
        return (s.filter(nw.col("hot")).group_by("grp")
                .agg(nw.col("t").min().alias("t_start"), nw.col("t").max().alias("t_last"),
                     nw.col("BATT_TEMP").max().alias("peak_c"), nw.col("rate").max().alias("max_rate"),
                     nw.col("PWR_HTR_STATE").mean().alias("heater_duty"), nw.len().alias("minutes"))
                .filter(nw.col("minutes") >= length).drop("grp").sort("t_start"))

    episodes = warming_episodes(minutes, slope_min.value, min_len.value)
    episodes.collect("polars").to_native()
    return (episodes,)


@app.cell
def _(mo):
    mo.md(r"""
    ## 4. Context from the shared lake and from the command log

    Narwhals joins match on equal keys, so "during the episode" is written as a cross join followed by a filter. That is
    fine here, because both sides are small. The command log sits in another PostgreSQL database, and DuckDB joins it
    in the same query.
    """)
    return


@app.cell
def _(con, dt, episodes, lakekit, nw):
    passes = lakekit.table(con, "lake.ref.passes")
    alarms = lakekit.table(con, "lake.derived.alarms").filter(nw.col("name") == "BATT_TEMP")
    commands = lakekit.table(con, "ops.public.commands")

    def during(events, time_col, minutes_before=0):
        """Rows of a table whose time falls inside an episode, or up to minutes_before ahead of it."""
        return (episodes.select("t_start", "t_last").join(events, how="cross")
                .filter(nw.col(time_col) >= nw.col("t_start") - nw.lit(dt.timedelta(minutes=minutes_before)),
                        nw.col(time_col) <= nw.col("t_last")))

    stations = (episodes.select("t_start", "t_last").join(passes, how="cross")
                .filter(nw.col("aos") < nw.col("t_last"), nw.col("los") > nw.col("t_start"))
                .group_by("t_start").agg(nw.col("station").n_unique().alias("stations_in_contact")))
    n_alarms = during(alarms, "scet").group_by("t_start").agg(nw.len().alias("batt_temp_alarms"),
                                                              nw.col("alarm_to").max().alias("worst_alarm"))  # 1 yellow, 2 red
    n_cmds = during(commands, "sent_at", minutes_before=30).group_by("t_start").agg(
        nw.len().alias("commands"), nw.col("mnemonic").n_unique().alias("distinct_mnemonics"))
    context = (episodes.join(stations, on="t_start", how="left").join(n_alarms, on="t_start", how="left")
               .join(n_cmds, on="t_start", how="left").sort("t_start"))
    ctx_local = context.collect("polars").to_native()
    ctx_local
    return commands, context, ctx_local


@app.cell
def _(mo):
    mo.md(r"""
    Which commands were sent around the first episode? (Every 37th command in the synthetic log is rejected.)
    """)
    return


@app.cell
def _(commands, ctx_local, dt, mo, nw):
    mo.stop(ctx_local.is_empty(), mo.md("_No episodes with these settings: lower the threshold._"))
    _e = ctx_local.row(0, named=True)
    (commands.filter(nw.col("sent_at") >= _e["t_start"] - dt.timedelta(minutes=30), nw.col("sent_at") <= _e["t_last"])
     .sort("sent_at").collect("polars").to_native())
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 5. Keep it, and check it against production

    `me` is your personal DuckLake: your own catalog and prefix. The shared lake stays read-only, so the same write to
    `lake` is refused. The production channel `BATT_WARMING` (`channels/batt_warming.py`) flags the same condition at
    1 Hz, so its flagged minutes should cover these episodes.
    """)
    return


@app.cell
def _(con, context, mo):
    con.execute("CREATE SCHEMA IF NOT EXISTS me.scratch")
    con.execute("DROP TABLE IF EXISTS me.scratch.batt_warming_episodes")
    context.to_native().to_table("me.scratch.batt_warming_episodes")  # the lazy frame is a DuckDB relation underneath
    try:
        con.execute("CREATE TABLE lake.derived.mine AS SELECT 1")
        _refused = "was NOT refused (check the attach mode)"
    except Exception as _e:
        _refused = f"refused: `{str(_e).splitlines()[0][:90]}`"
    mo.md(f"Saved **{con.sql('SELECT count(*) FROM me.scratch.batt_warming_episodes').fetchall()[0][0]}** episodes to "
          f"`me.scratch.batt_warming_episodes`. Writing to the shared lake {_refused}")
    return


@app.cell
def _(con, ctx_local, lakekit, mo, nw, t0, t1):
    _flag = (lakekit.table(con, "lake.derived.batt_warming").filter(nw.col("scet") >= t0, nw.col("scet") < t1, nw.col("eu") == 1)
             .select(nw.col("scet").min().alias("first"), nw.col("scet").max().alias("last"), nw.len().alias("flagged_seconds"))
             .collect("polars").to_native())
    _ep_min = int(ctx_local["minutes"].sum()) if not ctx_local.is_empty() else 0
    mo.md(f"Production `BATT_WARMING` flags **{_flag['flagged_seconds'][0]:,} s** "
          f"({_flag['flagged_seconds'][0] / 60:,.0f} min) in this span; the episodes above cover **{_ep_min} min**. "
          "They differ at the edges: the channel is 1 Hz and keeps short bursts, the episodes are minute means of at least "
          "the minimum length.")
    return


@app.cell
def _(mo):
    mo.accordion({
        "The same investigation in SQL": mo.md(r"""
    ```sql
    WITH m AS (SELECT time_bucket(INTERVAL 1 MINUTE, scet) AS t,
                      avg(value) FILTER (WHERE name = 'BATT_TEMP') AS batt_temp,
                      avg(value) FILTER (WHERE name = 'PWR_HTR_STATE') AS htr_on
               FROM chan(['BATT_TEMP', 'PWR_HTR_STATE'], current_date - 4, current_date - 1) GROUP BY ALL),
    s AS (SELECT *, regr_slope(batt_temp, epoch(t)) OVER (ORDER BY t RANGE BETWEEN INTERVAL 30 MINUTE PRECEDING AND CURRENT ROW) * 3600 AS rate FROM m),
    g AS (SELECT *, sum(CASE WHEN rate > 1 THEN 0 ELSE 1 END) OVER (ORDER BY t) AS grp FROM s),
    e AS (SELECT min(t) AS t_start, max(t) AS t_last, max(batt_temp) AS peak_c FROM g WHERE rate > 1 GROUP BY grp HAVING count(*) >= 20)
    SELECT e.*,
      (SELECT count(DISTINCT station) FROM lake.ref.passes p WHERE p.aos < e.t_last AND p.los > e.t_start) AS stations_in_contact,
      (SELECT count(*) FROM lake.derived.alarms a WHERE a.name = 'BATT_TEMP' AND a.scet BETWEEN e.t_start AND e.t_last) AS batt_temp_alarms,
      (SELECT count(*) FROM ops.public.commands c WHERE c.sent_at BETWEEN e.t_start - INTERVAL 30 MINUTE AND e.t_last) AS commands
    FROM e ORDER BY t_start
    ```
    SQL has a true regression slope, so its episode edges differ slightly from the difference used above.
    """),
        "Memory: why nothing above pulls raw rows": mo.md(r"""
    In the trade study, a week of raw rows pulled into Polars and aggregated there peaked at 7 GB, against 0.3 GB when
    DuckDB did the same work. One day pulled into pandas took 1.9 GB. Here only minute means and episode rows reach
    Python, and lakekit sets `memory_limit` so that bigger work spills to disk.
    """),
    })
    return


if __name__ == "__main__":
    app.run()
