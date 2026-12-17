# Reference

## lakekit

| Call | Returns |
|---|---|
| `connect(write=False, user=None)` | A DuckDB connection with the macros below and the catalog attached read-only as `lake`. `write=True` also attaches your personal lake as `me` (user from `LAKE_USER`, default `analyst1`) |
| `refresh(con)` | Re-lists closed and live days |
| `search(con, text)` | Channels matching a name, subsystem or description |
| `channel(con, name)` | One dictionary row |
| `frame(con, names, t0, t1)` | `chan()` as a lazy Narwhals frame |
| `wide(con, names, t0, t1, every='1m')` | Resampled means, one column per channel, plus `t` |
| `table(con, name)` | A catalog or attached table as a lazy Narwhals frame |
| `attach(con, name)` | A mission database from `config.MISSION_DBS`, read-only (`ops`: the command log) |

`connect()` sets `memory_limit` (`LAKE_MEMORY_LIMIT`, default 2GB) and spills beyond it.

| `lakekit.derive` | Does |
|---|---|
| `@channel(name, units, inputs, lookback=, tolerance_s=2)` | Registers a channel function: frame `t` + one column per input → `value` |
| `run_local(ch, **cols)` | Runs it on a small Polars frame |
| `inputs(con, ch, t0, t1)`, `preview(...)`, `sql_of(...)` | The aligned input frame; the result as Polars; the SQL DuckDB runs |
| `promote(ch, tests=[...])` | Writes `channels/<fn>.py`, `channels/tests/test_<fn>.py`, `pipelines/models/derived/<fn>.py` |
| `test(ch)`, `build_dev(ch)`, `compare(con, ch, t0, t1)` | pytest; dbt into `me` (target `dev`); build against preview |

| SQL macro | Returns |
|---|---|
| `telem(id, t0, t1)` | One channel by id, all columns, `[t0, t1)` |
| `chan(['NAME', …], t0, t1)` | `name, scet, value, label, units, alarm, dn, eu, src, channel_id` |
| `rollup('NAME', t0, t1, '60s'\|'1h')` | M4 buckets (`eu_first/min/max/last` with times, `eu_avg`, `n`, `alarm_max`) for closed days |

## Tables

| Table | Columns |
|---|---|
| `tlm.telemetry` | `channel_id, scet, ert, dn, eu, status, alarm, src, dict_version, loaded_at`. `src` is 0 for Kafka and 2 for replay; `alarm` is 0 none, 1 yellow, 2 red |
| `tlm.rollup_60s`, `tlm.rollup_1h` | `channel_id, bucket, n, t_first, eu_first, t_min, eu_min, t_max, eu_max, t_last, eu_last, eu_avg, alarm_max` |
| `ref.channels` | The dictionary: id, name, packet, type, calibration, units, limits, enum labels, `dict_version` |
| `ref.passes` | `pass_id, station, aos, los, duration_s` |
| `ref.runs` | `run_id, name, kind, t_start, t_end, owner, notes` |
| `ref.annotations` | `annotation_id, channel, t_start, t_end, author, text, tags, created_at` |
| `ref.derived_channels` | Registry of models tagged `derived_channel` |
| `derived.bus_power` | `PWR_BUS_P` = V × I |
| `derived.batt_temp_rate`, `derived.batt_warming` | `BATT_TEMP_RATE` (°C/h over 30 min), `BATT_WARMING` (flag above 1 °C/h), from `channels/` |
| `derived.alarms` | Alarm transitions |
| `detect.det_threshold` | Over-voltage windows |
| `detect.det_outlier` | Residual-sigma outlier minutes |
| `detect.det_trend_mk` | Mann-Kendall temperature trends |
| `reports.pass_summary` | Per-pass statistics |
| `ops.day_state`, `ops.kafka_offsets` | Writer state. `kafka_offsets` is append-only, one row per live-batch commit; the next offset of a partition is `max(next_offset)` (a DELETE there made parallel writers conflict, see [d1-ingest](d1-ingest.md)) |
| `ops.public.commands` (database `mission_ops`) | The synthetic command log: `cmd_id, sent_at, mnemonic, args, operator, result`, one every 47 min |

## HTTP

| Path (port 8080) | Returns |
|---|---|
| `/api/v1/tile/<name>/<level>/<i>.arrow` | Arrow M4 tile of 1000 buckets. Levels: `raw` (10 min), `100ms`, `1s`, `10s`, `1m`, `10m`, `1h`. Tile `i` covers `[i·span, (i+1)·span)` in epoch ms |
| `/api/v1/latest?ch=A,B` | Last values |
| `/api/v1/dictionary` | Channels, units, labels, limits |
| `/api/v1/stats` | Tile counters |
| `/live/v1/stream` | SSE: `points` every 250 ms, plus `alert` events |
| `/live/v1/recent?ch=NAME&since=<ms>` | Ring points |
| `/live/v1/alerts`, `/live/v1/status` | Live alerts; ring size and lag |
| `/lake/…` | S3, path style, bucket `lake` |

## MCP tools

| Tool | Does |
|---|---|
| `search_channels(text)` | Finds channels |
| `read_channel(name, start, end, max_points)` | Downsampled values; spans over 31 days use rollups |
| `list_passes(start, end)` | Ground contacts |
| `list_alarms(start, end, channel)` | Alarm transitions |
| `list_detections(start, end)` | Detection rows |
| `list_derived_channels()` | Registry |
| prompt / resource `lakekit_rules` | [RULES.md](../lake/lakekit/RULES.md) |
| `query(sql)` | One read-only statement, up to 500 rows |

## Credentials (demo only)

| Account | Password |
|---|---|
| PostgreSQL `lake_writer` / `lake_reader` / `analyst1` / `ops_reader` | `writer-demo` / `reader-demo` / `analyst1-demo` / `ops-demo` |
| S3 | `rootkey` / `rootsecret123` |
