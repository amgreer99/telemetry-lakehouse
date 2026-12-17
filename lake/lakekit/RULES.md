# Rules for AI assistants writing lakekit code

Spacecraft telemetry lakehouse. All data is synthetic. Times are UTC. Many users do not write SQL: give them Polars-style Python unless they ask for SQL.

## Connect and find things
- `import lakekit, narwhals as nw; con = lakekit.connect()` (read-only). `lakekit.connect(write=True)` also attaches the user's personal lake as `me`.
- Find channels: `lakekit.search(con, 'battery')`. One channel's row: `lakekit.channel(con, 'BATT_TEMP')`. Dictionary table: `channels` (name, subsystem, type, units, limits `warn_lo/warn_hi/crit_lo/crit_hi`, enum `labels`).
- Telemetry: `lakekit.frame(con, ['A', 'B'], t0, t1)` gives a lazy Narwhals frame (name, scet, value, label, units, alarm). `lakekit.wide(con, names, t0, t1, every='1m')` gives one column per channel plus `t`.
- Tables: `lakekit.table(con, 'lake.ref.passes')`. Also `lake.derived.alarms`, `lake.detect.*`, `lake.reports.pass_summary` and `lake.ref.runs`/`annotations`.
- Command log, a second mission database: `lakekit.attach(con, 'ops')`, then `lakekit.table(con, 'ops.public.commands')` (sent_at, mnemonic, args, operator, result).
- SQL users: `con.sql("FROM chan(['A'], t0, t1)")`, `telem(id, t0, t1)`, `rollup('A', t0, t1, '1h')`, or `mo.sql(..., engine=con)` in marimo.

## Keep the work in DuckDB
- Narwhals compiles to DuckDB, so filters, joins, resampling and windows run there and spill to disk. Call `.collect('polars')` only on a small result: aggregated or resampled data, or under about a day of one raw channel. Never pull a week of raw rows into pandas or Polars.
- `chan()` and `frame()` refuse spans over 31 days. Use `rollup()` or a derived table for those.
- Raw rates are 1 Hz, except packets 2, 9 and 10, which are 0.5 Hz. A `shift(n)` counts rows, not seconds.

## Narwhals on DuckDB: known gaps
- There are no filtered aggregates. Use `nw.when(cond).then(nw.col('x')).mean()` inside `agg`, and `.alias()` every aggregate.
- Lazy `shift`, `cum_sum` and `rolling_*` need `.over(order_by='t')`, plus `partition_by=` for several channels.
- Joins are equi-joins or `join_asof`. For an interval overlap (an event during a pass), do a `how='cross'` join and then a filter, on small frames only.
- There is no `regr_slope`. For a rate, use the difference over a fixed number of rows.
- `dt.truncate` works only with whole units (`'1m'`, not `'10s'`). For other intervals, use `lakekit.wide(..., every='10s')`.
- Do not use Ibis here: version 12 breaks on DuckDB 2.0, and its default window frame silently gives wrong answers.

## DuckDB 2.0
- `relation.fetchone()` is gone. Use `rel.fetchall()[0]`, or `con.execute(sql).fetchone()`.

## Derived channels (`lakekit.derive as ld`)
- A derived channel is one function, `@ld.channel('NAME', units=..., inputs=[...], lookback='30 minutes')`. It takes a frame with `t` plus one column per input and returns it `with_columns(value=...)`.
- Do not call `round()` in channel logic. If a channel looks back in time, set `lookback`.
- To check it: run it on a small frame with `ld.run_local(ch, X=[...])`, then on a real span with `ld.preview(con, ch, t0, t1)`. `ld.sql_of` shows the SQL.
- To ship it: `ld.promote(ch, tests=[...])` writes the files, `ld.test(ch)` runs the tests and `ld.build_dev(ch)` builds it into `me`. `ld.compare(con, ch, t0, t1)` checks the build. The user then commits and opens a merge request. A human reviews it, and production picks it up.

## Never
- Write to `lake`. It is read-only, so personal work goes to `me.<schema>.<table>`.
- Run `CHECKPOINT`, `merge_adjacent_files` or `cleanup_old_files`, or turn on data inlining, for telemetry.
- Read local files from a query, or put keys and passwords into notebooks.

## marimo
- Cells are reactive, and each name can be defined in only one cell. Use `_name` for cell-local names.
- After editing a notebook file, run `marimo check <file>`.
