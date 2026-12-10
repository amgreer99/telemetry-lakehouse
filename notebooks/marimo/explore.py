import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo
    import altair as alt
    import lakekit
    con = lakekit.connect()
    return alt, con, mo


@app.cell
def _(mo):
    mo.md("""
    # Telemetry explorer (marimo)
    Pick channels and a time span. Spans up to 2 days read raw samples through `chan()` (static keys, no catalog);
    longer spans read the 1 h rollups. **Synthetic data.**
    """)
    return


@app.cell
def _(con, mo):
    names = [r[0] for r in con.execute("SELECT name FROM channels ORDER BY subsystem, channel_id").fetchall()]
    picks = mo.ui.multiselect(options=names, value=["PWR_BUS_V", "BATT_TEMP"], label="Channels")
    span = mo.ui.dropdown(options={"last 1 h": 1, "last 6 h": 6, "last 24 h": 24, "last 2 days": 48, "last 7 days": 168},
                          value="last 6 h", label="Span")
    mo.hstack([picks, span])
    return picks, span


@app.cell
def _(alt, con, mo, picks, span):
    hours, chosen = span.value, list(picks.value)
    if not chosen:
        out = mo.md("_Pick at least one channel._")
    else:
        if hours <= 48:
            df = con.sql(f"""SELECT name, time_bucket(INTERVAL {max(1, hours * 3600 // 1500)} SECOND, scet) AS t,
                                    avg(value) AS value, min(value) AS lo, max(value) AS hi
                             FROM chan(?, now() - INTERVAL {hours} HOUR, now()) GROUP BY ALL ORDER BY t""",
                         params=[chosen]).df()
        else:
            df = con.sql(" UNION ALL ".join(
                f"SELECT name, bucket AS t, eu_avg AS value, eu_min AS lo, eu_max AS hi "
                f"FROM rollup('{n}', current_date - {hours // 24}, now(), '1h')" for n in chosen)).df()
        base = alt.Chart(df).encode(x=alt.X("t:T", title="UTC"))
        out = (alt.layer(base.mark_area(opacity=0.25).encode(y=alt.Y("lo:Q", title=None), y2="hi:Q"),
                         base.mark_line().encode(y=alt.Y("value:Q", title=None)))
               .properties(height=150, width=760).facet(row=alt.Row("name:N", title=None))
               .resolve_scale(y="independent")) if len(df) else mo.md("_No data for that selection._")
    out
    return


@app.cell
def _(mo):
    mo.md("## Latest alarms (from `lake.derived.alarms`)")
    return


@app.cell
def _(con):
    con.sql("SELECT scet, name, state, value, label FROM lake.derived.alarms ORDER BY scet DESC LIMIT 20").df()
    return


if __name__ == "__main__":
    app.run()
