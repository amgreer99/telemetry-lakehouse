# The stack as the testbed baseline (demo D0)

**Synthetic data only.** This page wires the example lakehouse into
[lakehouse-testbed](https://github.com/amgreer99/lakehouse-testbed) so that every other design can be compared with
it on the same bytes and the same answer key. It is demo D0 in the wiki's `landscape/demo-candidates.md`.

## Run it

```bash
pip install -e ../lakehouse-testbed duckdb==2.0.0 duckdb-extension-ducklake==2.0.0 \
    duckdb-extension-httpfs==2.0.0 duckdb-extension-postgres-scanner==2.0.0 boto3 pyarrow
testbed generate --tier day --out data/day-s0          # once per (tier, seed); every stack gets the same directory
./lake.sh d0-up                                         # empty lake: no simulated history, no simulator, no Dagster
PYTHONPATH=lake python testbed/d0.py --data data/day-s0 --out results/day-s0 --read catalog --runs 4
testbed/run_d0.sh data results tiny day week            # the whole round: reset, load, both read paths, reference
```

The driver runs from the host. It reaches PostgreSQL on `localhost:5433`, the store on `localhost:7070` (writer)
and Apache on `localhost:8080` (readers), the same defaults `lakecore.config` has outside Compose.

## What the adapter does

`lake/testbed_adapter.py`, class `TelemetryLakehouse`, implements the testbed's adapter contract (`load`, `run`,
`close`) and the harness's optional hooks (`feeds`, `visible_until`, `ingest_file`, `stats`).

| Step | Path through the stack |
|---|---|
| `load` | The testbed's day files are that day's **replay**. Each day goes through `lakectl`'s own close-day path: dedup against any realtime in `live/`, one file per day × packet at its static key, 60 s and 1 h rollups, one catalog commit, live batches removed, static keys verified against the commit. The testbed dictionary and contact plan replace `ref.channels`, the dictionary key and `ref.passes`. A second load of the same dataset (same `content_sha256`s) is skipped |
| `run`, `read="catalog"` | The testbed's workload SQL over the DuckLake catalog (`lake.tlm.telemetry`, `ref.channels`, `ref.passes`), attached read-only as `lake_reader`; data read through Apache |
| `run`, `read="keys"` | No catalog for telemetry ([D1](decisions.md#d1)): Q01 through `telem()`, Q02 through `chan()`, the rest over the closed days' static keys computed from the dictionary key. Only `ref.passes` (Q08) comes from the catalog |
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

## Results, 2026-12-16

One cloud container, 4 vCPU, 15.7 GB RAM, Docker 29.9 with every service on one host and the driver on the same
host: no link emulation, so these are not lab-link numbers. testbed 0.1.0, model 1.0.0, seed 0, DuckDB 2.0.0.
Raw results are in [testbed/results/2026-12-16/](../testbed/results/2026-12-16/).

### Correctness

All ten queries matched the answer key in all four passes, on tiny, day and week, through both read paths
[measured]. dense-day was not run: the testbed's generator was killed for lack of memory on this 15 GB box before it
wrote a dataset [measured]; that is reported to the testbed thread.

### Load through the batch path

| Tier | Rows | Days | Load, s | Rows/s | Telemetry files | Telemetry MB | Rollup files | Snapshots after load |
|---|---|---|---|---|---|---|---|---|
| tiny | 2,754,000 | 1 (6 h) | 1.67 | 1.65 M | 10 | 9.6 | 2 | 31 |
| day | 11,016,000 | 1 | 4.37 | 2.52 M | 10 | 16.3 | 2 | 31 |
| week | 77,112,000 | 7 | 28.5 | 2.70 M | 70 | 114.0 | 14 | 43 |

[measured], `load` in each summary. Load includes reading the testbed files, dedup, writing day × packet files and
rollups to Versity, the catalog commit and the static-key verify. Files per closed day: 10 telemetry (one per
packet) and 2 rollups [measured]. The testbed's own week files are 399 MB on disk including answers and events, so
our layout is not compared with it here.

### Query times, warm median of passes 2–4, ms (cold pass 1 in brackets)

Opening the reader (`lakekit.connect`, catalog attach, dictionary key, day listing) took 0.27–0.30 s and is outside
these times [measured].

| Query | day: catalog | day: keys | day: duckdb-parquet | week: catalog | week: keys | week: duckdb-parquet |
|---|---|---|---|---|---|---|
| Q01 raw window | 21.5 (41.7) | 13.5 (13.8) | 14.0 (17.1) | 23.6 (40.1) | 14.5 (19.1) | 31.3 (36.9) |
| Q02 multi-channel | 24.7 (29.0) | 21.0 (23.6) | 19.0 (21.2) | 25.6 (29.8) | 23.3 (27.3) | 38.7 (42.8) |
| Q03 M4 rollup | 22.2 (23.7) | 16.9 (32.6) | 24.6 (24.6) | 33.4 (44.7) | 55.6 (138.6) | 47.5 (51.7) |
| Q04 latest as-of | 78.3 (128.8) | 71.4 (123.2) | 144.6 (160.2) | 413.9 (780.0) | 425.0 (699.8) | 876.6 (814.7) |
| Q05 alarm counts | 164.0 (166.4) | 146.4 (147.8) | 167.8 (180.8) | 966.2 (1104.1) | 973.6 (1005.1) | 1177.6 (1244.4) |
| Q06 transitions | 41.4 (41.3) | 36.5 (36.9) | 35.6 (37.8) | 88.4 (92.2) | 115.1 (101.4) | 83.1 (94.6) |
| Q07 intervals | 29.8 (30.4) | 25.6 (25.0) | 23.9 (24.1) | 53.3 (63.1) | 82.1 (78.2) | 57.5 (65.2) |
| Q08 pass join | 48.2 (55.7) | 50.4 (61.1) | 41.7 (43.7) | 112.2 (114.5) | 172.8 (162.8) | 141.2 (132.2) |
| Q09 daily stats | 215.3 (214.3) | 219.4 (220.7) | 169.7 (160.3) | 1288.4 (1392.7) | 1418.8 (1403.2) | 1042.9 (1093.4) |
| Q10 bus power | 37.7 (41.6) | 29.6 (29.2) | 39.0 (37.0) | 86.8 (85.7) | 115.4 (106.0) | 106.4 (111.1) |

[measured], `queries` in each summary; tiny is in the raw results. `duckdb-parquet` is the testbed's reference:
DuckDB on the testbed's own files on local disk, with no store, no front door and no catalog.

What the numbers say, all [inference] from this one box:

- **Our stack is no slower than plain files on local disk for most queries**, even though every byte goes through
  Versity and Apache. On the week, the window queries (Q01, Q02), the snapshot (Q04) and the alarm scan (Q05) are faster,
  probably because day × packet files let a reader skip whole files and our zstd files are smaller to read.
- **Full scans grouped by day (Q09) are 24–36 % slower** than the reference on day and week, probably because
  every byte crosses HTTP twice (Versity, then Apache) where the reference reads local disk.
- **The catalog path and the static-key path are within noise of each other on a day.** On the week the key path is
  slower for Q03 and Q06–Q10, because the view lists all 70 keys and opens every footer, where DuckLake prunes files
  from its catalog statistics first. Q01 and Q02 use `telem()` and `chan()`, which compute only the needed keys, and
  are the fastest of the three. Analysts who scan whole weeks are better served by SQL over the catalog or by
  rollups, which matches [D1](decisions.md#d1)'s split.

### Overhead and deployment

| Measure | Value |
|---|---|
| Full stack (`./lake.sh up`) | 12 containers, 2.29 GB memory in `docker stats` with the simulator catching up [measured] |
| D0 stack (`./lake.sh d0-up`) after the week load | 9 containers, 0.77 GB; Kafka alone 0.32 GB [measured] |
| Steps from a clean host | Install Docker, clone, `./lake.sh up` [measured]. This box also needed the build to trust its egress proxy's CA, a property of the sandbox, not the stack |
| Time, images built | `./lake.sh up` 80 s including 7 simulated days and the first dbt build; `./lake.sh test` 12 of 12 in 104 s; `./lake.sh reset` 12 s; `./lake.sh d0-up` 15 s [measured] |
| Time, building images | Python image 140 s on this box [measured]; base image pulls were not timed |

## Not run yet

| Piece | Waiting on |
|---|---|
| Ingest rows/s at 1×, 10×, 100× through Kafka → `lakectl` | The testbed's Kafka feeder (milestone M3, being built). The adapter already declares `kafka-frames` and implements `visible_until` |
| Time from Kafka to visible | Same feeder, plus the harness's polling of `visible_until` |
| Repeated rounds with resource limits and results as rows | The harness (M4). `testbed/d0.py` makes 4 passes and keeps the testbed's `check` in every pass in the meantime |
| Replay, late data and duplicates | Fault profiles (M2); `ingest_file` is ready for them |
| dense-day (mission density) | A streaming generator in the testbed, or a larger box |
