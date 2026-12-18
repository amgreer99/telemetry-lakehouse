# The stack as the testbed baseline (demo D0)

Other demos that use this stack as their baseline: [D1, ingest](d1-ingest.md), [D2, query interfaces](testbed-d2.md),
[D3, parallel workers](d3-parallel-workers.md), [D4, front-door connectors](d4-front-doors.md), [D5, deployment effort](d5-deployment.md),
[D6, observability with OpenTelemetry](d6-observability.md), [D7, table formats on the same files](d7-table-formats.md), [D8, database or files](d8-database-or-files.md),
[D9, brokers](d9-brokers.md).

**Synthetic data only.** This page wires the example lakehouse into
[lakehouse-testbed](https://github.com/amgreer99/lakehouse-testbed) so that every other design can be compared with
it on the same bytes and the same answer key. It is demo D0 in the wiki's `landscape/demo-candidates.md`.

## Run it

```bash
pip install -e '../lakehouse-testbed[dev]' confluent-kafka duckdb==2.0.0 duckdb-extension-ducklake==2.0.0 \
    duckdb-extension-httpfs==2.0.0 duckdb-extension-postgres-scanner==2.0.0 boto3 pyarrow
ln -s <your datasets dir> data                          # testbed generate --tier day --out data/day-s0, etc.
testbed/run_round.sh testbed/rounds/d0-history-day.toml # reset, ./lake.sh d0-up, then `testbed round`
testbed/run_round.sh testbed/rounds/d0-stream-*.toml    # Kafka scenarios, each on a freshly reset stack
testbed report --results results/d0
```

`testbed/run_round.sh` resets the stack before every config, because each scenario needs an empty lake and empty
topics; all configs write into `results/d0`, so one report covers them. `testbed/d0.py` and `testbed/run_d0.sh` are
the driver used before the harness existed; they still work without it. Everything runs from the host: PostgreSQL on
`localhost:5433`, the store on `localhost:7070` (writer), Apache on `localhost:8080` (readers), Kafka on
`localhost:29092`, the same defaults `lakecore.config` has outside Compose.

## What the adapter does

`lake/testbed_adapter.py`, class `TelemetryLakehouse`, implements the testbed's adapter contract (`load`, `run`,
`close`) and the harness's optional hooks (`feeds`, `visible_until`, `ingest_file`, `stats`).

| Step | Path through the stack |
|---|---|
| `load` | The testbed's day files are that day's **replay**. Each day goes through `lakectl`'s own close-day path: dedup against any realtime in `live/`, one file per day × packet at its static key, 60 s and 1 h rollups, one catalog commit, live batches removed, static keys verified against the commit. The testbed dictionary and contact plan replace `ref.channels`, the dictionary key and `ref.passes`. A second load of the same dataset (same `content_sha256`s) is skipped |
| `run`, `read="catalog"` | The testbed's workload SQL over the DuckLake catalog (`lake.tlm.telemetry`, `ref.channels`, `ref.passes`), attached read-only as `lake_reader`; data read through Apache |
| `run`, `read="keys"` | No catalog for telemetry ([D1](decisions.md#d1)): Q01 through `telem()`, Q02 through `chan()`, the rest over the closed days' static keys computed from the dictionary key. Only `ref.passes` (Q08) comes from the catalog |
| `setup` | Before a stream: the testbed dictionary and contact plan, and a check that telemetry is empty. Frames then go Kafka → the running `lakectl ingest` container |
| `ingest_file` | A replay file for `[t0, t1)`: each day it touches is closed again through close-day, keeping lake rows outside the window and replacing every row inside it |
| `visible_until` | `max(scet)` in the catalog, which covers closed days and live batches |
| `stats` | Files, bytes and rows by area from the catalog, snapshots, per-container memory from `docker stats` |

The workload SQL runs as written except `::TIMESTAMPTZ` becomes a plain TIMESTAMP: the lake stores naive UTC, and a
TIMESTAMPTZ constant would cast the column and stop filter pushdown. The meaning is the same.

Two changes to the stack came with it. `lakectl.close_day` takes the replay as SQL (the simulator stays the default)
and an optional window for a partial replay. `lakectl ingest` reloads the dictionary from the catalog whenever it
meets an unknown layout, so a writer started before a new dictionary does not drop its channels.

Dagster stays off in D0 for a reason worth knowing: its hourly close-due closes any live day before today with the
**simulator** as the replay. Fed testbed data from Kafka, that would overwrite it with simulator values.

## Results, 2026-12-16, through the testbed harness

One cloud container, 4 vCPU, 15.7 GB RAM, Docker 29.9 with every service on one host and the harness on the same
host: **no link emulation**, so these are not lab-link numbers. lakehouse-testbed 0.2 (branch with the harness, PR 10
there, not yet merged), model 1.0.0, seed 0, DuckDB 2.0.0, threads = 4. Raw rows and the harness's report are in
[testbed/results/2026-12-16-harness/](../testbed/results/2026-12-16-harness/); the earlier pre-harness driver run is in
[testbed/results/2026-12-16/](../testbed/results/2026-12-16/) and agrees with it.

### Correctness

| Scenario | Checks passed |
|---|---|
| History, all four tiers (tiny, day, week, dense-day), catalog and key read paths | 320 of 320 (4 runs × 10 queries × 4 tiers × 2 paths) [measured] |
| Kafka clean at 1×, 10×, 100× and as fast as possible | 10 of 10 realtime, 10 of 10 after (where the span was the whole dataset) [measured] |
| Kafka `replay` (dropouts, then day replay) and `contacts` (realtime only during passes) | 10 of 10 realtime, 20 of 20 after the replay files closed the day [measured] |
| Kafka `messy` (dropouts, duplicates, reordering, bursts, then replay) | **2 of 10 realtime**, 20 of 20 after replay [measured] |
| Kafka `dup-reorder` (duplicates and reordering, no replay) | **2 of 10** [measured] |

**Finding: duplicates are visible until the day closes.** `lakectl ingest` writes every frame it receives; nothing
dedups realtime rows until close-day. With 1 % exact duplicates and 1 % resends, Q01 returned 5,514 rows where 5,400
are expected [measured]. That matches the design text ("duplicates and gaps are repaired" at close) but means
realtime answers are wrong whenever the link duplicates. Options: dedup within each minute batch on (channel_id,
scet) in `lakectl` (cheap, misses resends that cross a batch boundary), use the frame `seq` that ADR 0008 already
carries, or dedup at read time for the open day only. Not changed here: it is a design choice.

### Ingest through Kafka → `lakectl` (tiny tier, 2.75 M rows)

| Pace | Offered rows/s | Delivered and visible rows/s | Lag to visible, p50 / max s | Writer peak RSS |
|---|---|---|---|---|
| 1× (10 min) | 128 | 127 | 30 / 60 | 336 MB (container) |
| 10× (1 h of data) | 1,275 | 1,271 | 30 / 60 | |
| 100× (whole tier) | 12,754 | 11,340 | 27 / 61 | |
| As fast as the feeder can produce | 473,091 | 41,047 end to end | last rows 61 s after the feed | |

[measured], `feed_rows_per_s`, `ingest_rows_per_s`, `lag_s_*` in results.parquet. The writer is not the limit at
any of these rates: in the as-fast-as-possible run `lakectl` consumed, wrote and committed its first 2.0 M rows
within 8 s of starting, a lower bound of about **250,000 rows/s** [measured, asap-rerun-lakectl.log], about 90× the
mission's ~2,700 rows/s [arithmetic]. **Time to visible is set by the 60 s batch timer**, not by throughput: lag is
uniform between 0 and 60 s (p50 about 30 s, max 61 s) at every rate [measured]. A shorter timer would cut lag at the
cost of more files and snapshots per day; that trade-off is D1's question, now measured in [d1-ingest.md](d1-ingest.md).

Replay files closing a day went through `ingest_file` at 1.0–1.4 M rows/s [measured, `replay_rows_per_s`].

### Load through the batch path (history)

| Tier | Rows | Load, s | Rows/s | Telemetry files | Telemetry MB | Writer peak RSS |
|---|---|---|---|---|---|---|
| tiny | 2.75 M | 2.6 | 1.04 M | 10 | 9.6 | 0.7 GB |
| day | 11.0 M | 4.7 | 2.36 M | 10 | 16.3 | 2.0 GB |
| week | 77.1 M | 27.8 | 2.77 M | 70 | 114.0 | 2.4 GB |
| dense-day (643 channels, 5× rate) | 210.6 M | 117 | 1.80 M | 26 | 234.5 | **11.5 GB** |

[measured]. Each closed day also gets 2 rollup files. **Finding: close-day holds a whole day in memory.** At
mission density one day peaked at 11.5 GB of the box's 15.7 GB [measured]. **Fixed:** close-day now builds the day
one packet at a time; two dense days peak at 1.7 GB instead of 11.9 GB, with files identical row by row
([d3-parallel-workers.md § 7](d3-parallel-workers.md#7-memory-per-worker-at-mission-density)). The table above is
the old close-day.

### Query times, warm median of 3 runs after a cold run

| Query | week: catalog | week: keys | week: reference | dense-day: catalog | dense-day: keys | dense-day: reference |
|---|---|---|---|---|---|---|
| Q01 raw window | 21.7 ms | 12.0 ms | 28.3 ms | 28.5 ms | 22.7 ms | 42.2 ms |
| Q02 multi-channel | 34.4 ms | 22.1 ms | 39.6 ms | 32.4 ms | 48.3 ms | 51.1 ms |
| Q03 M4 rollup | 35.1 ms | 51.1 ms | 48.4 ms | 28.8 ms | 38.8 ms | 84.2 ms |
| Q04 latest as-of | 399 ms | 416 ms | 804 ms | 1.05 s | 1.13 s | 2.28 s |
| Q05 alarm counts | 983 ms | 969 ms | 1.16 s | 2.63 s | 2.49 s | 3.00 s |
| Q06 transitions | 87.2 ms | 112 ms | 82.5 ms | 62.0 ms | 75.6 ms | 117 ms |
| Q07 intervals | 54.0 ms | 76.3 ms | 54.9 ms | 51.8 ms | 46.8 ms | 80.5 ms |
| Q08 pass join | 112 ms | 152 ms | 127 ms | 61.1 ms | 96.5 ms | 141 ms |
| Q09 daily stats | 1.33 s | 1.34 s | 1.01 s | 3.29 s | 3.39 s | 2.56 s |
| Q10 bus power | 83.7 ms | 116 ms | 125 ms | 67.3 ms | 104 ms | 165 ms |

[measured]; tiny and day are in the report. "Reference" is the testbed's `duckdb-parquet`: DuckDB on the testbed's own
files on local disk, with no store, no front door and no catalog. Opening the reader (`lakekit.connect`, catalog
attach, dictionary key, day listing) takes about 0.3 s and is outside these times [measured].

What the numbers say, all [inference] from this one box:

- **Our stack is as fast as or faster than plain files on local disk for most queries**, even though every byte
  goes through Versity and Apache: 9 of 10 through the catalog at mission density, 7 of 10 on the week. Probably
  because day × packet files let a reader skip whole files, and our zstd files are about 4.5× smaller (234 MB
  against the testbed's 1,068 MB for dense-day).
- **Full scans grouped by day (Q09) are about 30 % slower**, probably because every byte crosses HTTP twice (Versity,
  then Apache) where the reference reads local disk.
- **Catalog and static keys are close.** Keys win the windows (Q01, Q02 on the week) because `telem()` and `chan()`
  compute only the needed files; the catalog wins week-long scans because DuckLake prunes files from its statistics
  where the key view opens every footer. This matches [D1](decisions.md#d1)'s split.

### Overhead and deployment

| Measure | Value |
|---|---|
| Full stack (`./lake.sh up`) | 12 containers, 2.29 GB memory in `docker stats` with the simulator catching up [measured] |
| D0 stack (`./lake.sh d0-up`) after the week load | 9 containers, 0.77 GB; Kafka alone 0.32 GB [measured] |
| Steps from a clean host | Install Docker, clone, `./lake.sh up` [measured]. This box also needed the build to trust its egress proxy's CA, a property of the sandbox, not the stack |
| Time, images built | `./lake.sh up` 80 s including 7 simulated days and the first dbt build; `./lake.sh test` 12 of 12 in 104 s; `./lake.sh reset` 12 s; `./lake.sh d0-up` 15 s [measured] |
| Time, building images | Python image 140 s on this box [measured]; base image pulls were not timed |

## Not covered yet

| Piece | Why |
|---|---|
| Lab-link emulation, resource limits per container | The harness records limits but this round ran everything unthrottled on one host |
| Ingest beyond one writer, shorter batch timers | Measured in demo D1: [d1-ingest.md](d1-ingest.md) |
| Realtime dedup | A design choice (see the duplicates finding) |
| Several seeds, repeated rounds | One seed (0) and one round so far |
