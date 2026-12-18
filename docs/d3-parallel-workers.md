# Parallel DuckDB workers (demo D3)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3 or the lab link.

The question: if many DuckDB worker processes share one lake (one PostgreSQL catalog, one store), how does each
kind of batch work scale from 1 to N workers, where does it stop, and why. This is "clustering" in the sense of
fragmenting work across many plain DuckDB processes, not a clustered query engine. Trino is here only as a reference
point. Streaming ingest by N `lakectl ingest` workers on Kafka is measured in demo D1, not here.

## What was run, and on what

| | |
|---|---|
| Host | One cloud container: **4 vCPU, 15.7 GB RAM**, Docker 29.9. PostgreSQL 18, Versity, Apache, Kafka and every worker on the same host; **no link emulation** |
| Software | DuckDB 2.0.0, DuckLake format 1.1 on PostgreSQL, dbt-core 1.12.8 + dbt-duckdb 1.11.1, Trino 484 (Hive connector) |
| Data | lakehouse-testbed 0.2, model 1.1.0, seed 0, generated with `testbed generate --tier day --duration-s N`: **month** (30 days, 163 channels, 330 M rows), **year** (365 days, 4.0 B rows), and two **dense** days (`--tier dense-day`, 643 channels at 5× rate, 421 M rows) |
| Driver | [testbed/d3/d3.py](../testbed/d3/d3.py): each worker is a separate OS process with its own DuckDB, as separate services or cron jobs would be. The parent samples each worker's RSS and the containers' CPU. Every backfill starts from an empty lake (`testbed/d3/reset.sh`) |
| Correctness | Backfills: lake row count equals the dataset's and every day is `verified` against its static keys. Scans: merged result checked against the testbed answer key. dbt: row count and an order-free hash of every table, 1 worker against N |
| Raw results | [testbed/results/d3/](../testbed/results/d3/) (4 cores shared) and [testbed/results/d3-pinned/](../testbed/results/d3-pinned/) (one core per worker); `python testbed/d3/summarize.py` prints every table below |

**Several hosts were not available**, so two settings stand in for them:

- **Shared:** N workers on the 4 cores, DuckDB threads split between them (1×4, 2×2, 4×1, 8×1). This answers "does
  splitting help on one machine".
- **Pinned:** the stack's containers pinned to CPU 3, worker *i* pinned to CPU *i* of 0–2 with one DuckDB thread.
  1, 2 and 3 pinned workers stand in for 1, 2 and 3 one-core hosts sharing one catalog and one store. This gives the
  per-worker speed-up and shows whether PostgreSQL or the store saturates first. It says nothing about network
  between hosts [inference].

## Results in one table

Speed-up is wall time at 1 worker divided by wall time at N. [measured] unless marked.

| Job | Shared 4 cores: 1 → 2 → 4 workers | Pinned: 1 → 2 → 3 one-core workers | What stops it |
|---|---|---|---|
| History backfill, **lakectl close-day as it is today** (month) | 124.5 s → 196.8 s → 283.6 s: **slower with every worker** | not run | Catalog conflicts on `ops.day_state`; each lost commit redoes the whole day |
| History backfill, **short-commit prototype** (month) | 122.5 s → 102.2 s → 101.2 s (1.2×) | 373.4 s → 198.4 s → 128.9 s (**1.9×, 2.9×**) | Shared: CPU (one worker already uses 88 % of the host). Pinned: nothing yet; PostgreSQL ≤ 3 % CPU |
| Reprocess in place (month, days already closed) | 210.7 s → 336.1 s at 4 workers, one worker starved | not run | Conflicts on `tlm.telemetry` itself; not fixable by reordering |
| dbt backfill, 5 models, `delete+insert` (month) | 15.8 s → 22.5 s → 41.0 s (8: 87.4 s) | not run | Conflicts between processes on the same model table; `dbt retry` loops |
| dbt backfill, `append` for empty days (month) | 15.8 s → 18.8 s at 4 (8: 24.0 s) | 30.6 s → 18.7 s → 17.1 s (1.6×, 1.8×) | dbt's fixed start-up per process; CPU |
| Q05 full scan, split by day, merged (month) | 6.6 s → 6.9 s → 7.4 s | 19.3 s → 10.6 s → 8.9 s (1.8×, 2.2×) | Shared: one DuckDB process already uses all cores. Pinned: store and Apache on the one remaining core |
| Q09 full scan, split by day (month) | 8.1 s → 8.5 s → 9.2 s | 27.2 s → 13.8 s → 10.7 s (2.0×, 2.5×) | as Q05 |
| Concurrent Q01 (6 h of one channel, random windows) | 1 client 58 q/s, 10 clients 202 q/s, 50 clients 149 q/s | 1 → 3 clients: 49 → 152 q/s (3.1×) | CPU; at 50 clients p95 626 ms |
| Trino single node, same files (month) | Q05 28.3 s, Q09 13.1 s warm (both correct) | | One DuckDB process: 6.6 s and 8.1 s |

## Findings

### 1. lakectl's close-day does not parallelise as written, because of a bookkeeping table

Two to eight workers each closing their own days, all correct at 1, 2 and 4 workers [measured]:

| Workers × threads | Wall s | Commit conflicts | Work redone after a conflict, s | Result |
|---|---|---|---|---|
| 1 × 4 | 124.5 | 0 | 0 | 30 of 30 days |
| 2 × 2 | 196.8 | 15 | 115.9 | 30 of 30 |
| 4 × 1 | 283.6 | 34 | 462.8 | 30 of 30 |
| 4 × 4 | 274.6 | 40 | 542.0 | 30 of 30 |
| 8 × 1 | 322.1 | 33 | 906.1 | **19 of 30**: two workers killed for memory (8 × 2.3 GB on 15.7 GB), one gave up after 8 retries |

Every conflict was `Transaction conflict - attempting to insert into table with index "14" - but another transaction
has deleted from it` [measured]. Table 14 is `ops.day_state`. Close-day keeps its whole day inside one transaction
(seconds long), and inside it does `DELETE` + `INSERT` on `ops.day_state`; then `verify_day` runs an `UPDATE` on it.
DuckLake decides this conflict **per table**, not per row: any transaction that inserts into a table another
transaction deleted from since it began loses [measured; consistent with round 1's exp3]. The loser rolls back,
and today's code can only redo the whole day: re-read the replay, rewrite the files, re-register.

### 2. A short commit removes the conflicts; then the host is the limit

The prototype `close-short` in `d3.py` does the same work in a different order for a day the lake does not hold
yet: build day rows, write the day × packet files and rollups at their static keys, check the keys' row count, and
only then open a transaction that registers the files and **appends** one `verified` row to `ops.day_state` (no
`DELETE`, no `UPDATE`). A lost commit retries only that transaction.

- **Zero conflicts at 1, 2, 4 and 8 workers** [measured]. Same rows, same files.
- Shared 4 cores: 122.5 → 102.2 → 101.2 s at 1, 2, 4 workers [measured]. One worker with 4 threads already keeps
  the host 88 % busy, so there is little left to gain on one machine.
- Pinned, one core per worker: 373.4 → 198.4 → 128.9 s, **2.9× at 3 workers** [measured]. PostgreSQL stayed at
  ≤ 3 % CPU and Versity ≤ 3 % [measured], so on separate hosts this job should keep scaling well past 3 workers
  until the store's write bandwidth or PostgreSQL's commit rate binds [inference]. Ten-plus workers were not tested.

This only covers **backfill of new days**. It keeps D5's rule that only lakectl writes telemetry, but relaxes "one
writer" to "one writer per day".

### 3. Reprocessing days in parallel conflicts on the telemetry table itself

Reprocess (force-close days the lake already holds) must end the day's old files and register new ones in one
transaction, so readers never see a half-replaced day. With 4 workers: 23 conflicts on `tlm.telemetry` (table 7),
380.8 s of redone work, 336.1 s wall against 210.7 s for one worker, and one worker gave up after 8 retries, leaving
its days at their previous (still correct, still verified) version [measured]. Because the conflict is on the
telemetry table, the short-commit trick does not apply. Run reprocessing through one worker, or have N workers
prepare and one committer commit [inference; not built].

### 4. dbt: parallel slices conflict on delete+insert, and one process needs a lot of memory

The five day-partitioned models (`bus_power`, `alarms`, `det_outlier`, `det_threshold`, `det_trend_mk`) were
backfilled over the month, one dbt process per contiguous day slice (`--vars backfill_from/backfill_to`, added to the
`core_days` macro), against tables created empty first. Each process retried failed models with `dbt retry`.

- With the models' `delete+insert`, slices conflict even though they touch different days: `attempting to delete
  from table … but another transaction has inserted into it`, again a per-table rule. 2 workers: 1 retry, 22.5 s;
  4: 6 retries, 41.0 s; 8: 24 retries, 87.4 s; 1 worker: 15.8 s [measured]. All runs finished with the same rows.
- With `--vars '{incremental_strategy: append}'` (safe only when the slice's days are known to be empty, i.e. a
  first backfill): no conflict cascade, 18.8 s at 4 and 24.0 s at 8 on the shared host; pinned 30.6 → 18.7 → 17.1 s
  [measured]. Each dbt process spends a few seconds starting and parsing [inference], so dbt slices pay off only when
  each slice has real work.
- **Memory is the stronger reason to slice.** One dbt process over the month peaked at **8.1 GB**; two slices 4.4 GB
  each, four 2.6–2.9 GB, eight 1.8 GB [measured]. A year in one process would need on the order of 100 GB
  [arithmetic, 8.1 GB × 12], so a year's backfill must be sliced by month or smaller whatever the core count.
- **A bug the 1-vs-N check found:** `derived.bus_power` read the current channel only for samples whose time + 2 s
  fell inside the run's days, so the last 2 s of the run's last day paired each voltage with a current sample up to
  2 s older than the right one. Row counts matched; values did not. This also happens in the normal incremental run
  whenever the day after the last recomputed day already exists. Fixed in `models/derived/bus_power.sql`; after the
  fix the hashes of all five tables are identical at 1, 2 and 3 workers [measured, d3-pinned dbt runs]. The shared
  dbt runs above ran before the fix (their `bus_power` hashes differ; timings are unaffected).

### 5. Split scans: no gain on one machine, near-linear per core

Q05 (alarm counts) and Q09 (daily stats) over the static keys, each worker reading only its days, partial results
merged in the parent (merge ≤ 0.05 s). Every run matched the answer key [measured].

- On the 4 shared cores, splitting made scans **slower** (Q05 6.6 → 7.4 s at 4 workers, 9.2 s at 8), because one
  DuckDB process already spreads a scan across every core, and each extra process adds its own start-up (opening a
  reader took 0.3 s for one, 0.8 s for four, 2.0 s for eight) [measured].
- Pinned: Q05 2.2× and Q09 2.5× at 3 one-core workers [measured]. Versity and Apache on the remaining core reached
  24–37 % and 14–22 % CPU [measured], so the store path is where several hosts would next press [inference].

### 6. Concurrent analysts

Q01-shaped requests (6 h of one channel, a new random window each time, through `telem()` on the keys):

| Clients | q/s | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|
| 1 | 58.2 | 16.5 | 22.1 | 25.2 |
| 10 | 202.0 | 49.5 | 78.2 | 97.0 |
| 50 | 148.6 | 328.4 | 626.3 | 807.6 |

[measured], shared 4 cores. Each client process held about 170 MB; 50 clients used 6 GB of the host. Throughput
peaks around 10 clients on 4 cores and falls past it. Pinned: 1 → 3 clients gave 49 → 152 q/s at unchanged p50
(19 ms) [measured].

### 7. Memory per worker, at mission density

D0 found that closing one dense day held 11.5 GB [measured, D0]. Here, two dense days:

| Close | Workers × threads | Wall s | Peak RSS per worker | Host used, peak |
|---|---|---|---|---|
| lakectl today (whole day in memory) | 1 × 4 | 278.0 | **11.6 GB** | 13.2 GB |
| same, DuckDB `memory_limit = 5GB` with spill | 1 × 4 | stopped by hand after 5 min: **more than 28 GB spilled to /tmp** | | |
| prototype, **packet by packet** | 1 × 4 | **109.8** | **2.3 GB** | 3.6 GB |
| prototype, packet by packet | 2 × 2 | 102.0 | 1.9 GB | 5.0 GB |

[measured]. Building each day packet by packet (dedup is per channel and a channel belongs to one packet, so the
files are the same; rollups are then read back from the day's packet files) bounds memory by the largest packet,
**cuts peak memory 5× and runs 2.5× faster** than holding the whole day. Checked on four days: telemetry rows and
every rollup column identical to the whole-day path, except `t_min`/`t_max` (see below). Two workers at mission
density fit easily this way; with today's close-day even one worker uses most of this host, and two would not fit.

**Side finding:** the rollups' `t_min`/`t_max` (`arg_min(scet, v)`) are not deterministic when a minute has several
samples at its min or max value; two runs of the *same* code gave different values [measured]. Values are right
either way, but rollup files are not byte-reproducible. `arg_min(scet, (v, scet))` would pick the earliest
[inference; not changed here].

**In lakectl (after D3).** `lakectl close-day` now builds the day one packet at a time. Unlike the prototype it
also handles a day the lake already holds (realtime rows, a reprocess, a partial replay), so it keeps the DELETE and
the file writes in one transaction. It runs in two steps: before the transaction, one streaming pass splits the replay
and the lake's own rows for the day into local zstd Parquet staging files by packet (the lake rows must be read
before the DELETE ends them); inside it, each packet is deduped from its staging files and written to its static key,
and the rollups are read back from those files. Same two dense days, same host, one process × 4 threads:

| Close | Wall s | Peak RSS | Host used, peak |
|---|---|---|---|
| lakectl before | 281.5 | 11.9 GB | 13.2 GB |
| **lakectl now** | **174.5** | **1.7 GB** | **2.7 GB** |
| lakectl now, reprocessing both days in place (`--force`) | 254.8 | 3.0 GB | 4.2 GB |

[measured, [testbed/results/close-day-per-packet/](../testbed/results/close-day-per-packet/)]. All 52 day × packet
files are identical row by row and in order to the old close-day's, both after the first close and after the
reprocess; the rollups match in every column except `t_min`/`t_max` (the side finding above) and `eu_avg`, which
differs by at most 2e-12, consistent with a different summation order [measured; the cause is inference]. The
staging pass took 32 s and 1.2 GB of local disk for one dense day [measured], which is why this is slower than the
prototype (it read the replay straight from the testbed's files). Staging goes to the system temp dir, or
`LAKECTL_STAGE_DIR`. The Kafka `replay` and `messy` stream rounds still pass 20 of 20 checks after the replay closes
the day [measured, tiny tier].

### 8. Trino as the reference

Trino 484, one node (coordinator also worker, 8 GB container, image defaults), Hive connector with a file metastore,
reading the same static keys through Apache as a Hive-partitioned external table (`day=/packet=` are Hive-style
already). Q05 28.3 s and Q09 13.1 s warm, both matching the answer key [measured], against 6.6 s and 8.1 s for one
DuckDB process on the same host. Trino with 3 workers was **not** run: on one 4-vCPU host it would measure
contention, not a cluster. Nothing here needs a cluster engine at these sizes [inference].

## A year of history

365 synthetic days, 4.02 B rows, 3,650 day × packet files [measured]:

| Job | Setting | Wall | Notes |
|---|---|---|---|
| Backfill, short commit, packet by packet | 2 workers × 2 threads, shared | **1,014 s (17 min), 3.97 M rows/s** | 0 conflicts, every day verified; each day took 5.1–6.2 s from first day to last, so a growing catalog did not slow commits; PostgreSQL 2.1 % CPU; peak RSS 4.0 GB per worker [measured] |
| Q05 full scan | 1 process × 4 threads | 74.7 s | peak RSS 6.4 GB [measured] |
| Q05 | pinned 1 → 3 workers | 204.5 s → 81.4 s (2.5×) | 2.2 GB per worker [measured] |
| Q09 full scan | 1 process × 4 threads | 93.9 s | 26,645 rows [measured] |
| Q09 | pinned 1 → 3 workers | 287.6 s → 111.7 s (2.6×) | Versity at 32–41 % of its core with 3 workers [measured] |

The year has no answer key (`--no-answers`; the key is computed in memory). Instead 1 and N workers were compared:
Q05 results are identical in every setting, Q09 identical between the 1- and 3-worker pinned runs; the 4-thread run's
Q09 has the same rows but a different hash after rounding means to 6 decimals, which fits floating-point summation
order [inference; not checked further]. Per-core scaling holds at a year (2.5–2.6× at 3), slightly better than at a
month, because the fixed start-up per worker is a smaller share [inference]. A year's backfill with today's
close-day and one worker would take about 25 minutes at its month rate [arithmetic: 4.02 B ÷ 2.65 M rows/s].

## What this means for the stack

All [inference] from the measurements above:

1. **Parallel batch work on one DuckLake is possible, but the code has to be written for it.** DuckLake's conflict
   rules are per table. Any job that deletes from a table conflicts with every concurrent job that inserts into it.
   Keep the commit short and append-only for parallel work; keep anything that replaces data in place to one
   committer.
2. **Change close-day before the real rate**, in two independent steps: build the day packet by packet (memory and
   speed, even with one worker), and move file writing before the transaction with an append-only day state (lets
   several workers backfill). Both are prototyped in `testbed/d3/d3.py`. The first is now in `lakectl` (§ 7, "In
   lakectl"); the short, append-only commit is not.
3. **Slice dbt backfills by month or smaller** for memory, and give a first backfill an `append` path. Partitioned
   Dagster backfills would do this; concurrency should be limited per model table.
4. **On one machine, more processes do not help** CPU-bound scans or closes: a single DuckDB process already uses
   every core. Splitting pays when it adds machines (pinned runs: 2.2–2.9× at 3) or bounds memory.
5. **No job here needed a cluster engine.** The catalog never went above 3 % CPU; the next limit is the store path
   and then the host count.
6. **The catalog's own ceiling is far away for batch work.** Demo D1 measured about 15 commits/s in total on this box
   with 1–8 lakectl writers committing small batches as fast as they could; extra writers queue (commit max 7–9 s)
   rather than fail, once the writer's `ops.kafka_offsets` bookkeeping was made append-only for the same reason as
   `ops.day_state` here [measured, D1, testbed/results/2026-12-17-d1/]. A year's backfill makes about one commit per
   day closed, so it uses a tiny fraction of that [arithmetic].

## Not covered

| Piece | Why |
|---|---|
| Real multiple hosts, network between them | One container; pinned cores stand in |
| 3- and 10-year tiers | Disk: one year of testbed input is 21 GB and the box had 61 GB; scaling is per day, so longer spans repeat the year [inference] |
| Trino with 3 workers | Same host; would not show cluster behaviour |
| Streaming ingest with N writers | Demo D1 |
| A queue of slices (more slices than workers) for dbt | Not built; each dbt process gets one slice |
| Smallpond or Dagster partitions as the fan-out | The driver uses plain processes; the conflict and memory findings apply to any fan-out |
