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
    import lakekit.derive as ld

    con = lakekit.connect(write=True)  # shared lake read-only, your personal lake as `me`
    day = dt.date.today() - dt.timedelta(days=2)  # a closed day
    next_day = day + dt.timedelta(days=1)
    return alt, con, day, dt, ld, lakekit, mo, next_day, nw


@app.cell
def _(mo):
    mo.md(r"""
    # From a question to a derived channel

    You will look at the power system, work out a new quantity, and turn it into a **derived channel**: one Python function
    that is unit-tested, built over all history, and kept up to date as telemetry arrives. You don't need any SQL.
    The data is **synthetic**.

    | Step | You do | lakekit does |
    |---|---|---|
    | 1–3 | Explore with Polars-style code | DuckDB runs it next to the data |
    | 4 | Write the channel as a function | runs it on test frames and on any span |
    | 5 | Write two tests | runs them with pytest |
    | 6 | Promote it | writes the files, builds it into your lake |
    | 7 | Merge | production runs it every 10 minutes |

    Each **Your turn** cell already runs. Change it and watch the cells below update. The solutions are in the folded
    sections. To get help from the AI panel (left sidebar), ask it something like *"plot the net power for the day"*.
    It knows lakekit's rules.
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 1. Find channels

    `lakekit.search` matches names, subsystems and descriptions.
    """)
    return


@app.cell
def _(con, lakekit):
    lakekit.search(con, "PWR").df()
    return


@app.cell
def _(mo):
    mo.md(r"""
    **Your turn:** search for `solar`, then for `battery`. Which channel tells you that the spacecraft is in eclipse?
    """)
    return


@app.cell
def _(con, lakekit):
    lakekit.search(con, "solar").df()
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 2. Look at three hours

    `lakekit.wide` returns one column per channel, resampled. It is a lazy frame, so nothing is read until `collect()`.
    The query runs in DuckDB, and only the 1,080 resampled rows come into Python.
    """)
    return


@app.cell
def _(alt, con, day, lakekit):
    power = lakekit.wide(con, ["PWR_BUS_V", "PWR_SA_I", "PWR_BUS_I"], f"{day} 00:00", f"{day} 03:00", every="10s")
    three_h = power.collect("polars").to_native()
    alt.Chart(three_h.unpivot(index="t")).mark_line(strokeWidth=1).encode(
        x=alt.X("t:T", title="UTC"), y=alt.Y("value:Q", title=None), row=alt.Row("variable:N", title=None)
    ).properties(height=110, width=700).resolve_scale(y="independent")
    return (power,)


@app.cell
def _(mo):
    mo.md(r"""
    In eclipse the solar array current drops to zero and the bus voltage falls as the battery discharges.

    ## 3. Work out a new quantity

    **Net power** into the battery is the bus voltage times the difference between the solar array current and the load
    current. It is positive while the battery charges and negative in eclipse.

    **Your turn:** add a `net_w` column with `with_columns`, and count the eclipse minutes in the day (`PWR_SA_I` below
    0.5 A). The orbit is 95 minutes and 37% of it is in eclipse, so expect about 530.
    """)
    return


@app.cell
def _(con, day, lakekit, next_day, nw):
    minutes = lakekit.wide(con, ["PWR_BUS_V", "PWR_SA_I", "PWR_BUS_I"], day, next_day, every="1m").with_columns(
        net_w=nw.col("PWR_BUS_V") * (nw.col("PWR_SA_I") - nw.col("PWR_BUS_I"))
    )
    eclipse_minutes = minutes.filter(nw.col("PWR_SA_I") < 0.5).select(nw.len()).collect().item()
    daily = minutes.select(
        nw.col("net_w").mean().alias("mean_net_w"), nw.col("net_w").min().alias("worst_w"), nw.col("net_w").max().alias("best_w")
    ).collect("polars").to_native()
    return daily, eclipse_minutes, minutes


@app.cell
def _(daily, eclipse_minutes, mo):
    _ok = 450 <= eclipse_minutes <= 610
    mo.vstack([
        mo.callout(mo.md(f"**{eclipse_minutes}** eclipse minutes: " + ("that matches the orbit." if _ok else "expected about 530; check the threshold.")),
                   kind="success" if _ok else "warn"),
        daily,
    ])
    return


@app.cell
def _(mo):
    mo.accordion({"The same in SQL, if you prefer it": mo.md(r"""
    ```sql
    SELECT time_bucket(INTERVAL 1 MINUTE, scet) AS t,
           avg(value) FILTER (WHERE name = 'PWR_BUS_V')
             * (avg(value) FILTER (WHERE name = 'PWR_SA_I') - avg(value) FILTER (WHERE name = 'PWR_BUS_I')) AS net_w
    FROM chan(['PWR_BUS_V', 'PWR_SA_I', 'PWR_BUS_I'], '2026-12-08', '2026-12-09') GROUP BY ALL
    ```
    In marimo, a SQL cell runs it with `mo.sql(..., engine=con)`.
    """)})
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 4. Make it a channel

    A derived channel is a function that takes a frame with `t` plus one column per input, and adds a `value` column.
    lakekit lines up the inputs: each current sample is matched to the voltage sample at most 2 s older, at the full 1 Hz
    rate. The decorator records the name, the units and the inputs, and the docstring becomes the description.

    **Your turn:** rename the channel if you like (`PWR_NET_P`). If you add a rolling mean or a `shift`, add
    `lookback="10 minutes"` so the first rows of each day have history.
    """)
    return


@app.cell
def _(ld, nw):
    @ld.channel("PWR_NET_P", units="W", inputs=["PWR_BUS_V", "PWR_SA_I", "PWR_BUS_I"])
    def net_power(f):
        """Net power into the battery: bus voltage times (solar array current minus bus load current)."""
        return f.with_columns(value=nw.col("PWR_BUS_V") * (nw.col("PWR_SA_I") - nw.col("PWR_BUS_I")))
    return (net_power,)


@app.cell
def _(mo):
    mo.md(r"""
    The same function runs in three places. Here it runs on a hand-made frame (Polars, no lake) and then on the whole day
    (DuckDB, 86,400 rows):
    """)
    return


@app.cell
def _(ld, net_power):
    ld.run_local(net_power, PWR_BUS_V=[28.0, 28.0], PWR_SA_I=[7.0, 0.0], PWR_BUS_I=[3.0, 3.0])
    return


@app.cell
def _(alt, con, day, ld, mo, net_power, next_day):
    preview = ld.preview(con, net_power, day, next_day)
    _chart = alt.Chart(preview[::30]).mark_line(strokeWidth=1).encode(  # every 30th sample is enough to plot
        x=alt.X("t:T", title="UTC"), y=alt.Y("value:Q", title=f"{net_power.name} [{net_power.units}]")).properties(height=180, width=700)
    mo.vstack([mo.md(f"{len(preview):,} rows, mean {preview['value'].mean():.1f} W"), _chart])
    return (preview,)


@app.cell
def _(minutes, mo, nw, preview):
    _a = preview["value"].mean()
    _b = minutes.select(nw.col("net_w").mean()).collect().item()
    mo.callout(mo.md(f"Channel mean {_a:.2f} W against step 3's minute means {_b:.2f} W "
                     f"({'they agree' if abs(_a - _b) < 1.0 else 'they differ; look at the inputs'})."),
               kind="success" if abs(_a - _b) < 1.0 else "warn")
    return


@app.cell
def _(con, day, ld, mo, net_power):
    mo.accordion({"The SQL DuckDB runs (for review)": mo.md(f"```sql\n{ld.sql_of(con, net_power, day, f'{day} 01:00')}\n```")})
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 5. Pin it down with tests

    Tests are small frames with known answers. They run in well under a second and need no lake, so every merge request
    runs them. Start each test name with `test_`.

    **Your turn:** add a case. What should a missing current sample give: zero, or nothing?
    """)
    return


@app.cell
def _(ld, net_power):
    def test_charging_in_sun_discharging_in_eclipse():
        out = ld.run_local(net_power, PWR_BUS_V=[28.0, 28.0], PWR_SA_I=[7.0, 0.0], PWR_BUS_I=[3.0, 3.0])
        assert out["value"].to_list() == [112.0, -84.0]


    def test_missing_current_gives_no_value():
        out = ld.run_local(net_power, PWR_BUS_V=[28.0], PWR_SA_I=[7.0], PWR_BUS_I=[None])
        assert out["value"].to_list() == [None]


    tests = [test_charging_in_sun_discharging_in_eclipse, test_missing_current_gives_no_value]
    for _t in tests:
        _t()
    return (tests,)


@app.cell
def _(mo):
    mo.md(r"""
    ## 6. Promote it

    The **Write files** button writes three files into the repo: `channels/<function>.py`, `channels/tests/test_<function>.py`,
    and the generated dbt model `pipelines/models/derived/<function>.py`. **Test and build** runs the tests and builds the
    channel over all history into your personal lake (`me.derived.<function>`). The shared lake is not touched. Then it
    compares the build with the preview.
    """)
    return


@app.cell
def _(mo):
    write_btn = mo.ui.run_button(label="Write files")
    overwrite = mo.ui.checkbox(label="overwrite existing files")
    build_btn = mo.ui.run_button(label="Test and build in my lake")
    mo.hstack([write_btn, overwrite, build_btn], justify="start")
    return build_btn, overwrite, write_btn


@app.cell
def _(ld, mo, net_power, overwrite, tests, write_btn):
    mo.stop(not write_btn.value, mo.md("_Not written yet._"))
    try:
        _files = ld.promote(net_power, tests=tests, overwrite=overwrite.value)
        _out = mo.md("Wrote:\n\n" + "\n".join(f"- `{f}`" for f in _files))
    except FileExistsError as _e:
        _out = mo.callout(str(_e), kind="warn")
    _out
    return


@app.cell
def _(build_btn, con, day, ld, mo, net_power, next_day):
    mo.stop(not build_btn.value, mo.md("_Not built yet._"))
    _ok, _log = ld.test(net_power)
    if _ok:
        _ok, _blog = ld.build_dev(net_power)
        _log += "\n\n" + "\n".join(_blog.splitlines()[-8:])
    _res = [mo.callout("tests and build passed" if _ok else "failed; see the log", kind="success" if _ok else "danger"),
            mo.md(f"```\n{_log}\n```")]
    if _ok:
        _res.append(mo.md(f"Build against preview for {day}: `{ld.compare(con, net_power, day, next_day)}`"))
    mo.vstack(_res)
    return


@app.cell
def _(mo, net_power):
    mo.md(rf"""
    ## 7. Merge it

    On your machine, in the repo:

    ```bash
    git switch -c channel/{net_power.model}
    pytest channels                                   # the same tests CI runs
    git add channels/{net_power.model}.py channels/tests/test_{net_power.model}.py pipelines/models/derived/{net_power.model}.py
    git commit -m "Add derived channel {net_power.name}"
    git push -u origin channel/{net_power.model}      # then open a merge request
    ```

    A reviewer reads the function, the tests and the generated SQL (step 4). Once it is merged and deployed, Dagster builds
    it over all history and then keeps it current. In this demo, that means `docker compose restart dagster` for Dagster
    to see the new model. Then the channel is `lake.derived.{net_power.model}`, and it is listed in
    `lake.ref.derived_channels` for notebooks and the MCP server.

    To change the logic later, edit `channels/{net_power.model}.py`. Then run `dbt build -s {net_power.model} --full-refresh`,
    or give it a new name if old values must stay comparable.
    """)
    return


if __name__ == "__main__":
    app.run()
