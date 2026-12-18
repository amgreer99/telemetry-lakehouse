# Table formats on the same files: DuckLake and Iceberg (demo D7)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3 or the lab link.

Demo D7 in the wiki's `landscape/demo-candidates.md`. It tests [ADR 0003](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0003-table-format.md)
(DuckLake on-prem, Iceberg if its triggers come up) with three questions:

1. Can the **same Parquet files** at our static keys be served by DuckLake and by Iceberg at once, and do other
   engines (Trino, DataFusion) get the same answers? Can a second engine share our DuckLake catalog?
2. How does each format handle **duplicates, replay and late corrections**? This is input to the realtime dedup
   decision the person deferred; nothing here chooses or implements a dedup fix.
3. What happens to the Iceberg side when `lakectl` **overwrites a static key in place** (ADR 0005)?

It changes nothing in the stack. It does not change ADR 0003; the last section lists what the numbers say for it.

## What was run

| | |
|---|---|
| Host | One cloud container: **4 vCPU, 15.7 GB RAM**, Docker 29.9, every service and client on the same host, **no link emulation**. 2026-12-17/18 |
| Software | DuckDB 2.0.0 (ducklake, iceberg, avro, httpfs extensions 2.0.0), DuckLake on PostgreSQL 18, PyIceberg 0.12.0, Trino 484 (image defaults, 8 GB cap), DataFusion 56 with datafusion-ducklake 0.10.0 (see the patch below) |
| Data | lakehouse-testbed 0.2, model 1.1.0, seed 0: **week** (77.1 M rows, 163 channels, 70 day × packet files) for the read tests; **day** (11.0 M rows) with fault profile **messy** (dropouts, outages, 1 % exact duplicates, 1 % resends 1–120 s later, 5 s reorder, then a replay) for the replay tests |
| Iceberg catalog | PyIceberg `SqlCatalog` in its own PostgreSQL database (`iceberg_d7`) beside the DuckLake catalog; metadata under `s3://lake/iceberg-d7/`. Trino reads the same catalog through its JDBC catalog type. Tables partitioned by `day(scet)`, format v2, 256 KB manifest target |
| Code | [testbed/d7/](../testbed/d7/): `register_iceberg.py`, `d7_adapters.py` (harness adapters), `replay.py`, `overwrite_in_place.py`, `plan.py`, `df_ducklake/` (Rust), SQL ports in `sql/trino` and `sql/datafusion`; round config [testbed/rounds/d7-week-formats.toml](../testbed/rounds/d7-week-formats.toml) |
| Raw results | [testbed/results/2026-12-17-d7/](../testbed/results/2026-12-17-d7/) |

Trino and DataFusion do not speak DuckDB's SQL, so Q01–Q10 were ported by hand (`arg_max` → `max_by` /
`last_value`, `FILTER (WHERE …)`, `date_bin`, `element_at`; Trino does not qualify `USING` columns). The answer key
checks the ports like every other path.

## Run it

```bash
pip install -e '../lakehouse-testbed[dev]' duckdb==2.0.0 duckdb-extension-{ducklake,httpfs,postgres-scanner,iceberg,avro}==2.0.0 \
    'pyiceberg[sql-postgres,pyarrow]' psycopg2-binary trino
testbed generate --tier week --out data/week-s0                     # and --tier day --out data/day-s0
testbed replay --data data/day-s0 --profile messy --out data/day-s0-replay-messy
./lake.sh reset && ./lake.sh d0-up
PYTHONPATH=lake testbed round --config testbed/rounds/d7-week-baseline.toml     # the week through close-day
python testbed/d7/register_iceberg.py --per-day                    # the same files into Iceberg
testbed/d7/trino.sh up && testbed/d7/df_ducklake/build.sh
PYTHONPATH=lake:testbed/d7 testbed round --config testbed/rounds/d7-week-formats.toml
PYTHONPATH=lake:testbed/d7 python testbed/d7/plan.py
for arm in ducklake-append ducklake-merge iceberg-append iceberg-append-merge; do
  PYTHONPATH=lake python testbed/d7/replay.py --arm $arm --out results/d7-replay; done
PYTHONPATH=lake python testbed/d7/replay.py --arm iceberg-upsert --max-batches 30 --out results/d7-replay
PYTHONPATH=lake:testbed/d7 python testbed/d7/overwrite_in_place.py --day 2026-01-04
```

DuckDB extensions come from the `duckdb-extension-*` wheels (install each wheel's file once with `INSTALL '<path>'`,
as the stack's image does); this sandbox cannot reach the extension repository.

## The answer first

All [measured] on this box and synthetic data unless tagged.

1. **One set of files, two formats, every engine correct.** PyIceberg `add_files` registered the lake's 70
   static-key files in Iceberg without copying or rewriting them: 7 per-day commits, 1.3 s in all. Seven read paths
   then ran Q01–Q10 four times each: **280 of 280 checks matched the answer key**.
2. **A second engine can share our DuckLake catalog, after a one-line fix.** DataFusion through datafusion-ducklake
   0.10.0 read our PostgreSQL catalog read-only and returned 10 of 10 correct answers. Unpatched, **every query
   failed**: the crate treats a file path the catalog marks absolute (`s3://lake/flight/telemetry/…`, which is
   how every static key is registered) as a key inside the bucket and asked for `s3:/lake/flight/…`. The same code is
   on the project's `main` as of 2026-12-17. The local patch is in `df_ducklake/absolute-paths.patch`; it is not
   filed upstream yet.
3. **Trino has no DuckLake connector.** Trino 484 ships Iceberg, Delta, Hive and a DuckDB-file connector, not
   DuckLake (its plugin directory). Trino reaches our data through Iceberg, or through Hive on the static keys as in
   D3.
4. **Neither format removes duplicates by itself.** Realtime minute batches appended as `lakectl` does today gave the
   same wrong answers in both formats: **2 of 10 realtime checks, 200,629 duplicate rows** in a day. A replay that
   **replaces the day** (DuckLake `DELETE`+`INSERT` in one transaction, Iceberg `overwrite`) fixed both: 10 of 10.
5. **`MERGE INTO` as the replay keeps every duplicate.** Trino's `MERGE` on (channel_id, scet) updated each
   duplicate row in place, so the day stayed at 2 of 10 with all 200,629 duplicates, and it left **1,298 delete
   files**, one per realtime file, after a 35 s commit.
6. **`MERGE … WHEN NOT MATCHED INSERT` per minute batch dedups realtime in DuckLake at about twice the commit cost.**
   Realtime answers went from 2 of 10 to **10 of 10** with no duplicates; the commit p50 went from 21 ms to 43 ms
   (p95 26 → 214 ms) over the whole day. The Iceberg equivalent available from Python (PyIceberg `upsert`) took
   **about 17 s per minute batch** and was stopped after 30 minutes of data.
7. **Iceberg appends slow down through the day; DuckLake's do not.** One PyIceberg append per minute: 87 ms in the
   first hour, 779 ms in the last (p50 479 ms). DuckLake: 21 ms first and last hour.
8. **Row-level corrections leave delete files that key readers do not see.** A one-hour correction into a closed
   day: DuckLake `DELETE`+`INSERT` wrote a deletion file, and a reader opening the data files directly (a static-key
   reader, or any engine that ignores deletes) saw **918,000 rows for an hour that holds 459,000**. Trino `MERGE`
   did the same in Iceberg. PyIceberg `overwrite` instead rewrote the whole day's file to a new path (copy-on-write)
   and wrote no delete file. This is lake-contract rule 4 measured again in both formats.
9. **Overwriting a shared key in place breaks the Iceberg side until it is re-registered.** After close-day rewrote
   a day's ten files at their keys, DuckLake, the static keys and DataFusion stayed 10 of 10. New Iceberg readers
   failed loudly: DuckDB and a restarted Trino passed **1 of 10** (`No magic bytes found`, `Malformed Parquet file`),
   because Iceberg still held the old file sizes. Re-registering the day took **0.13 s** and DuckDB was correct
   again; **Trino stayed broken until restarted**, because its default in-memory file cache had kept the bytes it
   read in between.

## Results

### 1. The same week through two formats and four engines

Warm median of 3 runs after a cold run, `threads = 4` where the engine takes it. 40 of 40 checks on every row.

| Path | Format | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | Ten, cold | Ten, warm |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `duckdb-ducklake` (today's reader) | DuckLake | 22 ms | 24 ms | 30 ms | 476 ms | 1.16 s | 85 ms | 56 ms | 119 ms | 1.68 s | 80 ms | 4.51 s | 3.73 s |
| `duckdb-keys` (static keys, no catalog) | none | 13 ms | 22 ms | 55 ms | 506 ms | 1.14 s | 112 ms | 79 ms | 155 ms | 1.72 s | 108 ms | 4.76 s | 4.04 s |
| `duckdb-iceberg` (iceberg extension) | Iceberg | 23 ms | 24 ms | 39 ms | 462 ms | 1.19 s | 96 ms | 67 ms | 123 ms | 1.70 s | 112 ms | 4.21 s | 3.90 s |
| `pyiceberg-duckdb` (PyIceberg plans, DuckDB reads) | Iceberg | 74 ms | 76 ms | 129 ms | 535 ms | 1.25 s | 183 ms | 160 ms | 221 ms | 1.74 s | 201 ms | 5.11 s | 4.58 s |
| `datafusion-ducklake` (patched) | DuckLake | 42 ms | 56 ms | 74 ms | 1.62 s | 2.49 s | 165 ms | 372 ms | 144 ms | 1.31 s | 119 ms | 6.35 s | 6.37 s |
| `trino-iceberg` (Trino 484, one node) | Iceberg | 287 ms | 288 ms | 343 ms | 3.22 s | 4.87 s | 459 ms | 407 ms | 739 ms | 1.86 s | 364 ms | 19.9 s | 14.7 s |
| `duckdb-parquet` (testbed reference, local disk) | none | 28 ms | 33 ms | 57 ms | 1.01 s | 1.39 s | 100 ms | 64 ms | 144 ms | 1.21 s | 121 ms | 4.53 s | 4.13 s |

[measured], [report.md](../testbed/results/2026-12-17-d7/report.md). Every path reads the lake's files through the
Apache front door except the reference. Readings, all [inference] from one box:

- **For DuckDB the table format hardly matters on a week**: the ten queries sum to 3.7 s through DuckLake and 3.9 s
  through Iceberg, warm. Both prune to the same files; the reading dominates.
- **PyIceberg planning costs about 25–40 ms a query** (catalog lookup, manifests, pruning in Python), visible on the
  short queries. DuckDB's own iceberg extension does the same work for about 5 ms.
- **DataFusion is slower on the as-of and alarm aggregations (Q04, Q05, Q07) and faster on the full daily scan
  (Q09)**. It reads the same files with the same pruning; the gap is in the engines, not the catalog.
- **Trino adds 0.25–0.3 s to every query** on one node, as D3 found through Hive.

Planning alone ([plan.jsonl](../testbed/results/2026-12-17-d7/plan.jsonl), median of 7, an open session):

| Path | Q01 (6 h) | Q04 (to an instant) | Q09 (whole week) |
|---|---|---|---|
| DuckDB + DuckLake, `EXPLAIN` | 3.9 ms | 4.3 ms | 4.2 ms |
| DuckDB + Iceberg extension, `EXPLAIN` | 5.3 ms | 5.2 ms | 5.2 ms |
| PyIceberg `plan_files` (10 / 60 / 70 files kept) | 24.8 ms | 37.6 ms | 35.7 ms |
| DataFusion + datafusion-ducklake, `EXPLAIN` incl. binding the snapshot | 20.2 ms | 26.5 ms | 24.6 ms |
| Trino Iceberg, `EXPLAIN` | 114 ms | 117 ms | 111 ms |

[measured]. At 70 files every catalog is cheap; ADR 0003's ~110 ms DuckLake pruning statement appears at a year of
files, not a week. DuckDB may defer part of DuckLake's file listing past `EXPLAIN`, so treat its row as a lower bound
[inference].

**Registering in Iceberg** ([register_iceberg.py](../testbed/d7/register_iceberg.py)): `add_files` of one day's ten
files took 0.14–0.34 s per commit (1.34 s for the week); Iceberg kept 7 snapshots and 7 manifests. The files carry no
Parquet field ids, so Iceberg readers map columns by name (`schema.name-mapping.default`, which `add_files` sets);
`uint8`/`int16` columns are read as Iceberg `int` without rewriting. Nothing was copied: the Iceberg table points at
`s3://lake/flight/telemetry/flight/day=…/packet=…/data.parquet`, the same objects DuckLake and `telem()` read.

### 2. Duplicates, replay and late corrections

One day under the messy profile, 1,298 realtime batches of 60 s of arrival time (lakectl's batch timer), one commit
each, then the day's replay file, then a one-hour late correction. Each arm on its own scratch table: DuckLake in its
own catalog (`ducklake_d7`, data under `s3://lake/d7-scratch/`, inlining off), Iceberg under `s3://lake/iceberg-d7/rt/`.
Checks: realtime against `answers/realtime/messy` (lost frames absent, duplicates counted once), after replay against
the clean key. [replay/](../testbed/results/2026-12-17-d7/replay/), [replay.py](../testbed/d7/replay.py).

| Arm | Realtime commit p50 / p95 (first hour → last hour) | Realtime checks | Duplicate rows visible | Replay closes the day | After replay |
|---|---|---|---|---|---|
| DuckLake, `INSERT` (as lakectl today) | 21 / 26 ms (21 → 21) | **2 / 10** | 200,629 | `DELETE` day + `INSERT` in one transaction: 2.8 s, 0 delete files, 1 file left | **10 / 10** |
| DuckLake, `MERGE … WHEN NOT MATCHED INSERT` | 43 / 214 ms (54 → 47) | **10 / 10** | 0 | same: 2.6 s | **10 / 10** |
| Iceberg, PyIceberg `append` | 479 / 780 ms (87 → 779) | **2 / 10** | 200,629 | PyIceberg `overwrite(day)`: 7.9 s, 0 delete files, 1 file left | **10 / 10** |
| Iceberg, `append`, replay by Trino `MERGE` | 420 / 749 ms (67 → 760) | 2 / 10 | 200,629 | Trino `MERGE` on (channel_id, scet), update + insert: 34.8 s (+1.3 s staging), **1,298 delete files**, 1,299 data files | **2 / 10**, 200,629 duplicates still there |
| Iceberg, PyIceberg `upsert`, insert-only | **16.5 / 20.8 s** (30 batches only) | not run | not run | `overwrite(day)`: 1.7 s | not run |

[measured]. What each shows:

- **Duplicates are a writer problem in both formats.** Neither DuckLake nor Iceberg has a primary key; both keep
  whatever is appended. The realtime failures and the duplicate count were identical in both.
- **Within-batch dedup is not enough.** The MERGE arm first kept one arrival per (channel_id, scet) inside each batch,
  which removed 125,444 rows; the MERGE against the table then removed another 75,185, the resends that crossed a
  batch boundary [measured, rows_delivered − rows_written, rows_written − rows]. Within-batch dedup alone would have
  left about 37 % of the duplicates [arithmetic].
- **DuckLake MERGE as write-time dedup is affordable at this rate on one day**: about 22 ms more per minute batch at
  p50, a p95 of 214 ms against a 60 s budget; batches that were all duplicates committed no file (1,272 files for
  1,298 batches). It was not tested against a table that holds a closed week or year beside the open day, where the
  anti-join has more files to prune [inference: pruning by scet stats should keep it to the open day; not measured].
- **PyIceberg `upsert` is not a realtime dedup path**: about 17 s per minute batch on 7,000-row batches, CPU-bound in
  the client. Iceberg write-time dedup would need an engine (Trino, Spark, Flink) doing `MERGE` per batch, which was
  not run here; Trino's `MERGE` of one whole day took 35 s.
- **Replace beats merge for replay.** Replacing everything in the day's interval removes duplicates and leaves no
  delete files in either format. `MERGE` matches each duplicate target row to the same source row and updates both,
  so duplicates survive [measured on Iceberg/Trino; the same SQL semantics apply to DuckLake's MERGE, not run].
- **PyIceberg wrote copy-on-write although the table asked for merge-on-read** (`UserWarning: Merge on read is not
  yet supported, falling back to copy-on-write`). Trino honoured merge-on-read.
- **Iceberg's per-commit cost grows with the day's commits.** 1,298 appends left 1,298 manifests; each PyIceberg
  append rewrites the manifest list, 87 ms → 779 ms over the day. This matches round 3's "per-minute commits: 1,440
  manifests" finding and is why Iceberg needs manifest rewriting and snapshot expiry; DuckLake's commit is a few rows
  in PostgreSQL and stayed at 21 ms.

**The late one-hour correction** into the closed day (459,000 rows, same values, later `ert`):

| Arm | Path | Commit | Data files / delete files after | Rows the format returns for the hour | Rows in the data files for the hour |
|---|---|---|---|---|---|
| DuckLake | `DELETE` hour + `INSERT` | 0.45 s | 2 / **1** | 459,000 | **918,000** |
| Iceberg | PyIceberg `overwrite(hour)` (copy-on-write) | 4.3 s | 2 / 0 (the day's file rewritten to a new path) | 459,000 | 459,000 |
| Iceberg | Trino `MERGE` (merge-on-read) | 3.2 s | 1,300 / **1,299** | 467,728 (duplicates kept) | **1,341,013** |

[measured]. A reader that opens data files without applying deletes (a static-key reader, `read_parquet` on the
paths, an engine without delete support) double counts after the DuckLake or Trino path. The copy-on-write path is
correct for such a reader but moves the data off its key. Our design does neither: close-day with a window rewrites
the day × packet files **at the same keys** (ADR 0005), measured in D0 at 1.0–1.4 M rows/s and in part 3 below.

### 3. One set of keys under both formats, then close-day overwrites a key

`overwrite_in_place.py` on the week: Q01–Q10 through four readers, then one hour of 2026-01-04 sent again through
the stack's own path (`ingest_file` → `lakectl close_day` with a window, 5.4 s), which rewrote that day's ten files
at their keys, then the readers again, then the day re-registered in Iceberg.
[overwrite_in_place.jsonl](../testbed/results/2026-12-17-d7/overwrite_in_place.jsonl).

| Reader | Before | After the overwrite, sessions from before | After, new sessions (Trino restarted) | After re-registering the day in Iceberg |
|---|---|---|---|---|
| DuckDB + DuckLake | 10 / 10 | 10 / 10 | 10 / 10 | 10 / 10 |
| DataFusion + DuckLake (new snapshot per query) | 10 / 10 | 10 / 10 | 10 / 10 | 10 / 10 |
| DuckDB + Iceberg | 10 / 10 | 10 / 10 (cached footers) | **1 / 10**: `No magic bytes found at end of file` | 10 / 10 |
| Trino + Iceberg | 10 / 10 | 10 / 10 (cached) | **1 / 10**: `Malformed Parquet file` | **1 / 10** until Trino was restarted again, then 10 / 10 |

[measured]. Each rewritten file was a few hundred bytes larger (`loaded_at` changes; 1,460,398 → 1,460,866 bytes
for packet 1); Iceberg's manifest still recorded the old size, so readers looked for the footer in the wrong place.
Re-registering the day (one transaction: drop the day's entries, `add_files` the same ten keys) took 0.13 s.
Trino's image ships an in-memory file cache (`fs.memory-cache`, 2 GB, 24 h TTL) keyed by path, which served the
pre-overwrite bytes to a new session in the first attempt and kept the bad reads after the fix in the second.

Here the replayed values equalled the originals, so "correct" from a cached session means "unchanged". With a real
correction the same sessions would have returned the **old values without an error** [inference, consistent with
the stale-session finding behind lake-contract rule 10].

## What this says for ADR 0003

The decision is unchanged; these are inputs to it.

- **"Reversible by one re-registration job" holds**, with a condition. Registering a week took 1.3 s and every engine
  read it correctly. But dual registration is not passive: every close-day or reprocess that rewrites a key must
  re-register that day in Iceberg in the same job, and long-lived Iceberg readers with file caches (Trino by
  default) must be restarted, as rule 10 already asks of DuckDB sessions.
- **The "heavy engine must read the tables" trigger is weaker than it was**: Trino reads the lake through Iceberg
  registration of our own files, and DataFusion reads DuckLake directly once the absolute-path bug is fixed. A
  native Trino DuckLake connector does not exist.
- **Replay and dedup are not a reason to change format.** Both formats behave the same for duplicates; whole-day
  replace is correct in both; row-level MERGE leaves delete files in both. DuckLake's cheap commits made per-batch
  MERGE dedup affordable where PyIceberg's was not.
- **Iceberg on-prem would need manifest maintenance from day one** if fed per-minute commits: the append cost grew
  9× in one day without it.

## For the deferred realtime dedup decision

Recorded, not chosen. What the formats contribute to the options listed in [testbed.md](testbed.md):

| Option | What D7 measured |
|---|---|
| Dedup within each batch only | Misses about 37 % of the duplicates under the messy profile (the resends crossing a batch boundary) |
| Write-time anti-join against the table (DuckLake `MERGE … WHEN NOT MATCHED INSERT`) | Realtime 10 of 10; commit p50 21 → 43 ms, p95 26 → 214 ms, one day; scale beyond one open day untested |
| The same in Iceberg | PyIceberg `upsert` ~17 s per minute batch; an engine-side `MERGE` per batch not tested |
| Leave realtime alone; whole-day replace at close | Correct in both formats (10 of 10 after replay); duplicates visible until then |
| `MERGE` the replay into realtime | Wrong in Iceberg/Trino: duplicates survive; 1,298 delete files |
| Dedup at read time for the open day | Format-independent; not tested here |

## Not covered

| Piece | Why |
|---|---|
| Timelake on Versity with concurrent appends | Not run; Timelake is a one-person v0 library, and the Iceberg arms already cover its format |
| Trino or Spark `MERGE` per realtime batch | Not run; the whole-day Trino MERGE (35 s) suggests it would not fit a 60 s budget on this box [inference] |
| DuckLake `MERGE` dedup with a year of closed days in the table | Not run |
| DataFusion over Iceberg (iceberg-rust) | Not run; the question was whether DataFusion can share the DuckLake catalog |
| Writing to our DuckLake from DataFusion | Not tried: only `lakectl` writes telemetry (lake-contract rule 1) |
| Lab-link emulation, several seeds | One box, one seed |

## Side observations

- `./lake.sh d0-up` on an already loaded testbed lake re-runs `init`, which replaces `ref.passes` with the
  simulator's contact plan; Q08 then fails (20 passes instead of 35) until the testbed's contact plan is reloaded. It
  happened here after the container restarted [measured, `overwrite_in_place_run1_day03.jsonl`]; that first run is
  kept but superseded by the run on 2026-01-04.
- Some catalog snapshots on the D0 lake carry no author, for example the one right after a close-day and one
  between dbt's model commits [measured, `ducklake_snapshot_changes`, snapshots 54 and 57]; lake-contract rule 6 expects an author on every commit. Not investigated.
- Building the stack's images on this sandbox needed its egress CA in the image build, as D0 noted. The Dockerfiles
  were changed only locally for the build and not committed.
