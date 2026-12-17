# Ingest head-to-head (demo D1)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3 or the lab link. This
is demo D1 from the wiki's `landscape/demo-candidates.md`: our writer (`lakectl`) against
[Arc](https://github.com/Basekick-Labs/arc) and the [Apache Iceberg Kafka Connect
sink](https://iceberg.apache.org/docs/1.10.1/kafka-connect/), plus `lakectl` split across parallel workers. It is
measured against the D0 baseline in [testbed.md](testbed.md), not re-derived, and every result is tied back to the
ingest research at the end.

## Answer first

1. **Rows per second do not separate the three.** Draining an 11 M-row Kafka backlog on one 4-vCPU box,
   `lakectl` reached 540,000 rows/s with one worker, Arc 556,000 (MessagePack) and 194,000 (Line Protocol), and the
   Iceberg sink 153,000 with 10 s commits [measured]. The slowest is about 57 times the mission's ~2,700 rows/s
   [arithmetic]. Arc's own server is the cheapest per row (0.5 µs of CPU); our Python bridge to it costs twice that.
   **Splitting `lakectl` by packet raises the ceiling**: on the week tier (77 M rows) 1, 2 and 4 workers drained
   0.82, 1.19 and 1.70 M rows/s, at the same 1.4–1.7 µs of CPU per row [measured]. Splitting also found a bug: our
   offsets bookkeeping made parallel writers conflict in the catalog until one gave up. It is fixed in this branch,
   and after the fix the shared catalog accepted about 15 commits a second however many workers pushed (section 4).
2. **Freshness is set by each writer's commit rule, not by its speed.** New data was queryable 2 s (p50) and at most
   4 s after the feeder sent it with Arc (its 5 s buffer), 27 s / 61 s with `lakectl` at its 60 s timer and 5 s /
   10 s with a 10 s timer [measured]. The Iceberg sink at 60 s commits showed 25 s / 60 s, the same as `lakectl` at 60 s; at its default 300 s the whole 216 s tiny feed finished before the first commit, and data became visible 105 s after the feed ended [measured]. The cost of freshness is files and catalog commits, below.
3. **No stack removed duplicates at ingest, and none was hurt by late or out-of-order data.** With 1 % exact
   duplicates and 1 % resends, every stack returned 2 of 10 queries correct in realtime, exactly as D0 found for
   ours; with only late and out-of-order delivery, every stack returned 10 of 10 [measured]. Each repairs
   duplicates later, in its own way: `lakectl` when the replay closes the day, Arc when its replay delete-and-rewrite
   runs or, for Line Protocol writes only, in compaction at least an hour later, and the Iceberg sink only through
   a replay overwrite (its 1.10.1 release has no upsert mode) [measured, doc]. We checked Arc's compaction directly: after an hour it removed only the exact copies from the Line Protocol table, kept every resend (a resend has a later receive time, so it is not the same row) and removed nothing from the MessagePack table; both still scored 2 of 10 [measured]. So the other stacks
   do not answer the realtime-dedup question for us; they defer it the same way, which keeps the decision in
   [PR 2](https://github.com/amgreer99/telemetry-lakehouse/pull/2) open.
4. **Neither other product can read our Kafka frames.** Arc has no Kafka consumer, and a Kafka Connect converter
   makes one record per message while a frame carries a whole packet. Both needed a bridge that we wrote (decode
   frames, then post MessagePack or Line Protocol to Arc, or produce one JSON record per sample for the sink). Any
   deployment of either would carry that bridge [measured].
5. **Overhead and deployment favour `lakectl` and Arc over the sink.** `lakectl` is one 330 MB container; Arc is one
   Go binary at 150–430 MB plus the bridge; the sink is a Kafka Connect JVM at about 1 GB RSS, a plugin directory
   we assembled from Maven because Iceberg publishes no runtime bundle, a JDBC catalog, and the bridge
   [measured].

## What ran, and where

| | |
|---|---|
| Box | One cloud container, 4 vCPU, 15.7 GB RAM, Docker 29.9; everything on one host, no link emulation (the same box type as D0) |
| Data | lakehouse-testbed 0.2 + this branch, model 1.0.0, seed 0: `tiny` (6 h, 2.75 M rows, 643 channels at 1×) for paced runs; `day` (11.0 M rows) and `week` (77.1 M rows) for drains |
| Kafka | apache/kafka 4.1.0 from the example lakehouse, one broker; frames are ADR 0008 typed frames keyed by packet |
| `lakectl` | This repository, DuckDB 2.0.0, DuckLake on PostgreSQL 18, files through Versity; one container per worker |
| Arc | v26.09.4 (AGPL-3.0) **built from source** (its image is on ghcr.io, whose blob host this sandbox cannot reach), embedded DuckDB 1.5.5; config in lakehouse-testbed `stacks/arc/arc.toml`: auth and phone-home off, WAL off (its default), buffer at its code defaults (50,000 rows or 5 s), scheduled compaction moved to 04:05 so no run was compacted halfway |
| Iceberg sink | Apache Iceberg Kafka Connect sink 1.10.1 in Kafka Connect 4.1.0 (distributed, one worker, 1 GB heap), JDBC catalog in its own PostgreSQL database, warehouse on local disk; `stacks/iceberg-connect/` |
| Adapters | lakehouse-testbed `arc` and `iceberg-connect` (new), this repository's `TelemetryLakehouse` (D0) |
| Harness | `testbed round` for paced runs (a timing counts only when its answer is correct); `testbed/d1/drain.py` for backlog drains; `testbed/d1/arc_dedup.py` for Arc's compaction |

Only one stack ran at a time. Arc and the Connect worker stayed up but idle while `lakectl` ran, and the D0
stack's own writer and live edge were stopped while Arc and the sink ran. Raw rows: `testbed/results/2026-12-17-d1/`.

## 1. Ceiling: draining a backlog

The paced runs cannot find a ceiling, because the feeder tops out near 470,000 rows/s and D0 already showed
`lakectl` keeping up with it. A drain removes the feeder: the whole dataset is written to `tlm.rt` first, with no
consumer running, then the writer starts and the clock runs until every row is committed and visible. Short commit
rules were used so batches fill by row count: `lakectl` 5 s timer and 2 M-row batches, Arc's defaults, the sink
with 10 s commits.

| Run | Data | Rows | Drain s | Rows/s | CPU µs/row (all processes) | Arc or Connect server CPU s | Bridge CPU s | Peak MB (sum) |
|---|---|---|---|---|---|---|---|---|
| `lakectl`, 1 worker | day | 11,016,000 | 20.4 | 539,895 | 1.54 | | | 855 |
| `lakectl`, 2 workers | day | 11,016,000 | 16.4 | 672,960 | 1.70 | | | 1,768 |
| `lakectl`, 4 workers | day | 11,016,000 | 15.1 | 730,395 | 1.97 | | | 2,528 |
| Arc, MessagePack columnar | day | 11,016,000 | 19.8 | 556,109 | 1.70 | 6.0 | 12.8 | 152 (Arc) |
| Arc, Line Protocol | day | 11,016,000 | 56.9 | 193,554 | 5.93 | 39.3 | 26.1 | 186 (Arc) |
| Iceberg sink, 10 s commits | day | 11,016,000 | 72.0 | 152,989 | 9.84 | 65.9 | 42.5 | 985 (Connect) |
| `lakectl`, 1 worker | week | 77,112,000 | 94.1 | 819,814 | 1.50 | | | 1,038 |
| `lakectl`, 2 workers | week | 77,112,000 | 65.0 | 1,186,130 | 1.66 | | | 1,833 |
| `lakectl`, 4 workers | week | 77,112,000 | 45.3 | 1,702,666 | 1.43 | | | 3,510 |

[measured], one run each. The day-tier drains last 15–20 s, so container start-up is a large share of them; the
week tier is the better measure of `lakectl` scaling. Each 2 M-row batch holds about 1 GB in the worker, so memory
grows with workers, not with data.

What it says:

- **`lakectl`'s ceiling is about 0.5 M rows/s per worker on this box**, and it costs about 1.5 µs of CPU per row
  [measured]. Round 3 drained a 9.6 M-row backlog at about 670,000 rows/s and named the Python consume loop as the
  limit; this is the same order with the real writer (decode, Parquet, catalog commit) instead of a stand-in.
- **Arc's server is not the limit in either Arc run; the bridge is.** With MessagePack the server spent 6 s of CPU on
  11 M rows (0.54 µs/row) and the Python bridge 12.8 s. With Line Protocol the server spent 39 s parsing text
  (3.6 µs/row), so Line Protocol costs Arc about 7 times the CPU of MessagePack [measured]. Arc's own claim of
  38.1 M records/s is on a laptop with its own client and data shape [doc]; we did not try to reproduce it.
- **The Iceberg sink is the slowest and heaviest**: 153,000 rows/s, 6 µs of Connect CPU per row and about 1 GB RSS,
  plus 3.9 µs/row in the bridge that turns frames into JSON records [measured]. That is still 57 times the mission
  rate.

## 2. Freshness, files and commits (paced runs)

The tiny tier fed through Kafka at 100× (12,750 rows/s offered) with each stack's commit rule, then the ten queries
against the answer key. Lag is wall-clock seconds between the feeder sending a sample and the stack showing it.

| Stack | Scenario | Ingest rows/s | Lag p50 / max s | Realtime checks | Clean-key checks (2 runs) | Files | Snapshots (lakectl, Iceberg) or HTTP posts (Arc) | Peak RSS MB | CPU s |
|---|---|---|---|---|---|---|---|---|---|
| arc-lp | kafka-clean-100x | 12,430 | 2 / 4 | 10/10 | 10/10 | 56 | 401 | 365 | 40.4 |
| arc-msgpack | kafka-clean-100x | 12,628 | 2 / 4 | 10/10 | 10/10 | 59 | 420 | 331 | 37.4 |
| iceberg-connect-300s | kafka-clean-100x | 8,592 |  /  | 10/10 | 10/10 | 1 | 1 | 1,055 | 47.1 |
| iceberg-connect-60s | kafka-clean-100x | 10,575 | 25 / 60 | 10/10 | 10/10 | 4 | 4 | 975 | 46.9 |
| lakectl-10s | kafka-clean-100x | 12,274 | 5 / 10 | 10/10 | 10/10 | 22 | 50 | 330 | 35.8 |
| lakectl-300s | kafka-clean-100x | 5,988 | 30 / 58 | 10/10 | 10/10 | 2 | 30 | 320 | 45.8 |
| lakectl-60s | kafka-clean-100x | 11,354 | 26 / 61 | 10/10 | 10/10 | 4 | 32 | 324 | 39.9 |
| arc-lp | kafka-duplicates-100x | 12,796 | 2 / 4 | 2/10 | 2/10 | 56 | 395 | 381 | 47.5 |
| arc-msgpack | kafka-duplicates-100x | 12,783 | 2 / 4 | 2/10 | 2/10 | 59 | 420 | 345 | 44.2 |
| iceberg-connect-60s | kafka-duplicates-100x | 10,797 | 25 / 61 | 2/10 | 2/10 | 4 | 4 | 1,022 | 50.6 |
| lakectl-60s | kafka-duplicates-100x | 11,567 | 27 / 61 | 2/10 | 2/10 | 4 | 32 | 328 | 42.0 |
| arc-lp | kafka-late-100x | 12,482 | 2 / 15 | 10/10 | 10/10 | 58 | 372 | 383 | 41.0 |
| arc-msgpack | kafka-late-100x | 12,565 | 2 / 15 | 10/10 | 10/10 | 60 | 391 | 341 | 39.8 |
| iceberg-connect-60s | kafka-late-100x | 10,579 | 24 / 60 | 10/10 | 10/10 | 4 | 4 | 1,049 | 48.6 |
| lakectl-60s | kafka-late-100x | 11,336 | 27 / 62 | 10/10 | 10/10 | 4 | 32 | 328 | 39.4 |
| arc-lp | kafka-messy-100x | 11,703 | 2 / 14 | 2/10 | 20/20 | 168 | 375 | 454 | 47.5 |
| arc-msgpack | kafka-messy-100x | 11,758 | 2 / 14 | 2/10 | 20/20 | 168 | 394 | 426 | 44.5 |
| iceberg-connect-60s | kafka-messy-100x | 9,891 | 25 / 59 | 2/10 | 20/20 | 1 | 6 | 1,051 | 54.3 |
| lakectl-60s | kafka-messy-100x | 10,609 | 26 / 60 | 2/10 | 20/20 | 0 | 34 | 799 | 48.5 |

[measured], one run each; ingest rows/s is the rate the writer kept up with (the feeder offered 12,750); Arc's last column counts the bridge's HTTP posts, as Arc has no snapshots. The Iceberg 300 s run has no lag figure because no commit landed during its 216 s feed.

Per day at the mission rate, from each stack's rule [arithmetic, from the measured behaviour]:

| Writer and rule | Commits (snapshots) a day | Files a day before any rewrite | What rewrites them |
|---|---|---|---|
| `lakectl`, 60 s timer | 1,440 | 1,440 live batches | Close-day: 66 day × packet files + 2 rollups (ADR 0002) |
| `lakectl`, 10 s timer | 8,640 | 8,640 | Same |
| `lakectl`, 300 s timer | 288 | 288 | Same |
| Arc, 5 s buffer (2,700 rows/s never fills 50,000 rows) | none (no catalog) | about 17,280 | Hourly compaction (at least 1 h after the last write into the hour), then daily |
| Iceberg sink, 60 s / 300 s commits | 1,440 / 288 | one per commit per day partition | Nothing: the sink never compacts; an Iceberg maintenance job must |

At 100× the 2 M-row batch cap, not the 300 s timer, decided when `lakectl` wrote (a 2 M-row batch filled in about
160 s), so the 300 s row's lag is not the timer's; at the mission rate a 300 s batch holds 810,000 rows and the timer
decides [arithmetic].

## 3. Duplicates, late and out-of-order data on every stack

Four fault profiles from the testbed. `duplicates` and `late` are new in this branch of lakehouse-testbed: they split
D0's `dup-reorder` into its two halves so a failure can be blamed on one fault.

| Profile | What it does to delivery | lakectl | Arc (MessagePack) | Arc (Line Protocol) | Iceberg sink |
|---|---|---|---|---|---|
| `clean` | Every frame once, in order | 10/10 | 10/10 | 10/10 | 10/10 |
| `duplicates` | 1 % exact duplicates, 1 % resent 1–120 s later | **2/10** | **2/10** | **2/10** | **2/10** |
| `late` | Arrival jitter up to 5 s, about 4 outages a day released as 20× bursts | 10/10 | 10/10 | 10/10 | 10/10 |
| `messy` | Dropouts plus all of the above, then replay files close each day | 2/10 realtime, **20/20 after replay** | 2/10, **20/20** | 2/10, **20/20** | 2/10, **20/20** |

[measured]; realtime checks against the realtime answer key, "after replay" against the clean key with two runs.
The eight failing queries are the same on every stack and fail the same way, by counting duplicates (Q01 returned
5,514 rows where 5,400 are expected) [measured].

How each stack treats them:

| | Duplicates at ingest | Late / out-of-order | Replay that closes a day |
|---|---|---|---|
| `lakectl` | Written as received; removed when the day closes | Fine: rows are sorted by (channel, scet) in each file; arrival order never matters | Close-day rewrites the day × packet files from the replay (ADR 0005), then the live batches are removed |
| Arc | Written as received. Compaction drops rows that share **tags** and time, so only Line Protocol (or row-format MessagePack with tags) writes can ever be deduplicated; columnar MessagePack, Arc's fast path, has no tags [doc: `internal/compaction/dedup.go`]. Hourly compaction skips any hour partition holding a file younger than 1 hour, and refuses settings below 1 hour [doc: `internal/compaction/hourly.go`] | Fine: late rows land in their hour partition as new files | No overwrite: the adapter calls Arc's delete API for `[t0, t1)` (a rewrite of the affected files), then writes the replay |
| Iceberg sink | Appended as received; no upsert or id-column dedup in the Apache sink 1.10.1 [doc: `IcebergSinkConfig`] | Fine | The sink cannot overwrite; a second writer (PyIceberg here) commits a copy-on-write `overwrite` of the interval beside it |

### Arc's compaction, measured

The `duplicates` profile on the tiny tier was written to two fresh Arc databases at 02:03 UTC, one per protocol, then
compaction was triggered at 03:05 UTC, once every file was over an hour old (`testbed/d1/arc_dedup.py`, Arc running
with `hourly_min_files = 2`; at the default of 10, and with files under an hour old, it ran no jobs) [measured]:

| Protocol | Rows written (expected 2,754,000) | Files before → after | Rows after compaction | Distinct (channel, time) | Checks |
|---|---|---|---|---|---|
| MessagePack (columnar, no tags) | 2,809,658 | 58 → 6 | 2,809,658 | 2,754,000 | 2/10 |
| Line Protocol (`channel_id`, `packet` as tags) | 2,809,658 | 58 → 6 | 2,782,032 | 2,754,000 | 2/10 |

Line Protocol compaction removed 27,626 of the 55,658 extra rows. Every row left is distinct once `ert` is included,
so the survivors are the resends [measured]. That matches the code: rows that share tags and time are collapsed only
when the **whole row** is identical (`SELECT DISTINCT *` within repeated keys) [doc: `internal/compaction/dedup.go`].
A resent packet carries its new earth-receive time, so Arc would keep it unless the bridge dropped `ert`, which is
information the lake keeps on purpose. Arc's compaction therefore cannot stand in for close-day: it removes only
byte-identical copies, an hour or more later, and only for tagged writes.

## 4. Parallel `lakectl` workers and catalog commits

`lakectl ingest` now takes `LAKECTL_PARTITION` (the partition of `tlm.rt` it owns; frames are keyed by packet, so
each worker owns a fixed set of packets and therefore disjoint live keys) and `LAKECTL_FLUSH_S` (the batch timer,
default 60). Offsets are stored per partition in the same catalog commit as the files, now append-only (below). A commit that
fails is retried (up to 20 times, `LAKECTL_COMMIT_RETRIES`), and `LAKECTL_POLL_MAX` (frames per Kafka poll,
default 5,000) lets a test force small batches.

**Where contention starts.** Large batches barely contend: on the week tier 39–40 commits of 2 M rows had 0, 1 and 1
conflicts with 1, 2 and 4 workers, all retried [measured]. To find the catalog's limit, a *commit storm* forces tiny
batches (`LAKECTL_POLL_MAX=100` frames, `LAKECTL_MAX_ROWS=1500`, 1 s timer: about 2,300 rows a commit) and drains the
tiny tier.

The first storm, with the code as it was, failed at two workers. `lakectl` stored each partition's next offset with
`DELETE` then `INSERT` on `ops.kafka_offsets` in the same commit as the files. DuckLake refuses to commit an insert
into a table that another open transaction deleted from ("Transaction conflict - attempting to insert into table
with index 15 - but another transaction has deleted from it"), even when the rows are disjoint. Worker 0 lost 20
retries in a row and exited while worker 1 carried on [measured: 39 commits, 20 conflicts, then the exception]. With
75,000-row batches the same code conflicted on 8 of 46 and 10 of 48 commit attempts at 2 and 4 workers, all
recovered [measured]. In production a crashed writer would restart from its stored offset, so nothing is lost, but
the Parquet it had written for the failed batch stays in `live/` with no catalog entry [inference].

The fix is in this branch: offsets are append-only (one row per commit, about 1,440 a day per worker at 60 s) and
readers take `max(next_offset)` per partition. The storm again:

| Workers | Commits | Conflicts seen by `lakectl` | Commits per second (all workers) | Commit s p50 / max | Rows/s |
|---|---|---|---|---|---|
| 1 | 1,188 | 0 | 13.7 | 0.046 / 0.13 | 31,746 |
| 2 | 1,404 | 0 | 15.6 | 0.042 / 8.9 | 30,502 |
| 4 | 1,512 | 1 | 15.9 | 0.045 / 6.9 | 28,910 |
| 8 | 1,260 | 2 | 15.6 | 0.048 / 6.8 | 34,154 |

[measured], one run each, PostgreSQL 18 catalog in the same box.

- **The shared catalog serialises at about 15–16 commits a second** on this box, however many workers push. Extra
  writers wait rather than fail: the median commit stays near 45 ms, but the slowest grows from 0.13 s to 7–9 s
  [measured]. That DuckLake's own commit retry absorbs the conflicts, which is where the long tails come from, is
  [inference].
- **That ceiling is far above what the design needs.** At 60 s batches, 15 commits a second would carry about 900
  writers [arithmetic]. It matters only for jobs that make thousands of small commits; a dbt run or close-day that
  commits per channel would meet it (handed to the D3 thread, which owns those jobs).
- **Any `DELETE` on a table shared by concurrent writers is a conflict waiting to happen.** `ops.day_state` is still
  updated when a day changes state; with one writer per partition that happens a few times a day, and no conflict
  was seen here. The D3 thread hit exactly this in parallel close-day (each lost commit redid the whole day) and
  removed it with an append-only `day_state` in its prototype (telemetry-lakehouse PR 4, `docs/d3-parallel-workers.md`).

## 5. Overhead and deployment

| | `lakectl` | Arc | Iceberg sink |
|---|---|---|---|
| Processes beyond Kafka | 1 container per worker; PostgreSQL catalog and the object store are shared with the rest of the lake | 1 Go binary (+ our bridge) | 1 Kafka Connect JVM (+ our bridge) + a catalog (JDBC on PostgreSQL here; a REST catalog in most deployments) |
| Memory while ingesting | 320–330 MB per container at 100×; 0.85 GB peak with 2 M-row batches in a drain | 150 MB (MessagePack drain) to 430 MB (paced, Line Protocol) | About 1 GB RSS (1 GB heap) |
| CPU per row (drain) | 1.5–2.0 µs | 0.5 µs server + 1.2 µs bridge (MessagePack); 3.6 + 2.4 µs (Line Protocol) | 6.0 µs Connect + 3.9 µs bridge |
| Getting it running here | Part of `./lake.sh d0-up` | `go build` of the tagged source (Go 1.26 toolchain fetched automatically), one TOML file; telemetry phone-home must be switched off | Kafka tarball, a Maven POM to assemble 99 jars (Iceberg ships no runtime zip to Maven), a worker config, a connector config, a catalog database |
| Licence | Ours | AGPL-3.0 core; CLA | Apache-2.0 |

[measured] for memory and CPU; the rest is what this run needed.

## Against the research

| Research claim | Source | D1 result | Verdict |
|---|---|---|---|
| Kafka → writer with 60 s commits puts data about a minute behind, p50 ~30 s | round3/kafka-ingest §4.1 (stand-in writer: 30.0 / 59.5 / 60.2 s) | `lakectl` 27 s p50, 61 s max; D0 30 / 60 s | **Confirms** |
| Sub-minute commits multiply files and catalog publications | round3/kafka-ingest §4.1 | 10 s timer: 5 s / 10 s lag for 6× the commits and files (8,640 a day) | **Confirms**; the price is now measured on the real writer |
| A 1-hour backlog drains in seconds; the Python consume loop sets the pace | round3/kafka-ingest §4.1 (9.6 M rows in 14.3 s) | 11 M rows in 20 s with one `lakectl`; decode and Parquet writing run in the same loop | **Confirms** the order of magnitude |
| `lakectl` keeps up with ≥ 250,000 rows/s | D0 (lower bound, feeder-limited) | 540,000 (day) to 820,000 (week) rows/s with one worker, 1.7 M with four | **Confirms and raises** the lower bound |
| PostgreSQL is a fine catalog for concurrent writers | Round 1 exp3; ADR 0004 | True for appends: 8 writers, no failures, about 15 commits/s in total. False for a `DELETE` on a table other writers insert into, which conflicts on every overlap | **Confirms, with a rule**: shared bookkeeping tables must be append-only |
| The Iceberg sink needs a Connect cluster and a catalog, commits every 5 min by default, exactly-once | landscape/stream-to-table-writers | All true here; it also needed a decoder bridge and a hand-assembled plugin directory | **Confirms**, with two costs the page did not list |
| Open question: can the sink write our frames without a schema registry? | landscape/stream-to-table-writers | No registry needed (schemaless JSON into a pre-created table), but frames cannot go in directly: one message becomes one record | **Answered** |
| "None [of the stream-to-table writers] writes our static keys" | landscape/stream-to-table-writers | Neither Arc nor the sink chose our keys; both pick their own names (Arc `db/measurement/YYYY/MM/DD/HH/…`, the sink `data/scet_day=…/`) | **Confirms** |
| Arc: "compaction drops duplicate rows that share tag set and timestamp" | landscape/arc | True only for writes that carry tags (Line Protocol); columnar MessagePack writes are never deduplicated; and not before an hour has passed | **Refines** |
| Arc: optional Arrow Flight SQL listener | landscape/arc | Not in v26.09.4 (found by the D2 thread; only on unreleased `main`) | **Contradicts**; D2 is correcting the page |
| Arc vendor claim, 38.1 M records/s | landscape/arc (vendor README) | Not reproduced; on our narrow schema through our bridge the server used 0.54 µs/row, which suggests about 1.8 M rows/s per core for the server alone [inference] | **Not tested as claimed** |
| Realtime duplicates are repaired at close; the design accepts them until then | D0 finding; ADR 0005/0007 | Every other stack behaves the same way or later | **Confirms** that deferring dedup is the norm, not a gap peculiar to us |
| Practice: dedup dumps against live data with Iceberg `MERGE` | landscape/stream-to-table-practice (Gemini) | The open sink cannot do it at all; a separate writer must | **Consistent** with "not for us" |

Not tested: the WAL-fed writer with no broker (`no-broker-and-wal`), Arc with its WAL on, Kafka restarts and writer
crashes (round 3 measured 0 duplicates and 0 losses for a crash between commits), and anything over the lab link.

## Smaller findings

- **`lakectl` silently skips data if its offset has been deleted.** The consumer sets no `auto.offset.reset`, so
  librdkafka's default (`latest`) applies: when the stored offset is below the topic's start, it jumps to the end
  and reports only a warning [measured: the first drain attempt lost the backlog this way, because the testbed's
  frames carry a past `ert` as their Kafka timestamp and a 3-day retention deleted them]. Round 3 flagged the same
  default on the existing consumers (§6, item 6). Not changed here; `earliest` plus an alert would be the fix.
- **Arc types each flushed file from its values.** A flush in which every `eu` was null was written with `eu` as a
  string column, and DuckDB's union of the files then read `eu` as VARCHAR (found by the D2 thread on the week tier).
  The adapter casts in its read view.
- **Arc warns on every write of old timestamps** ("possible backfill or clock skew"), so a replay of past days logs
  one warning per flush.

## Reproduce

```bash
cd telemetry-lakehouse
pip install -e '../lakehouse-testbed[dev]' confluent-kafka duckdb==2.0.0 duckdb-extension-ducklake==2.0.0 \
    duckdb-extension-httpfs==2.0.0 duckdb-extension-postgres-scanner==2.0.0 boto3 pyarrow 'pyiceberg[sql-postgres]' \
    msgpack psutil requests
for t in tiny day week; do testbed generate --tier $t --out data/$t-s0; done
TESTBED=../lakehouse-testbed testbed/d1/run_d1.sh all        # paced rounds, drains, then week drains and the commit storm
python testbed/d1/summarise.py results/d1                     # the tables on this page
```

Arc and Kafka Connect are started by `run_d1.sh` from lakehouse-testbed `stacks/`; the Arc compaction check is
`testbed/d1/arc_dedup.py --phase write`, then `--phase compact` at least an hour later.
