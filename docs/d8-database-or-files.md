# Database or files: QuestDB and IoTDB against our Parquet layout (demo D8)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3 or the lab link.

Demo D8 in the wiki's `landscape/demo-candidates.md` asks: if a time-series database held the history instead of
our Parquet files, what would it cost in bytes on disk, load time and memory, and how fast are the two queries a
display or analyst makes most, one channel over a window (Q01) and one channel downsampled over the whole span (Q03)?
The two databases are [QuestDB](https://questdb.com) (COSMOS's history store) and
[Apache IoTDB](https://iotdb.apache.org), whose storage is the TsFile format. It changes nothing in the stack and no
decision; the last section says what the numbers mean for [ADR 0002](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0002-storage-layout.md).

## What was run

| | |
|---|---|
| Host | One cloud container: **4 vCPU, 15.7 GB RAM**, cgroup v1, Docker 29.9, **one side at a time** (the other servers stopped), every client on the same host, no link emulation. 2026-12-18 |
| Data | lakehouse-testbed 0.2, model 1.1.0, tier **dense-day**, seed 0: **210.6 M rows**, 643 channels at 5× rate, one day, about the mission's density. The testbed's file is one 1,067.8 MB zstd Parquet file with one row group per channel |
| Our side | `./lake.sh d0-up`, then the day through `lakectl`'s close-day (one file per day × packet at its static key, zstd, one catalog commit), read by DuckDB 2.0.0 through the DuckLake catalog and through the static keys; and the testbed's `duckdb-parquet` reference on its own file |
| QuestDB | 10.2.0 open source, one container, loaded by the testbed's `questdb` adapter with server-side `INSERT … SELECT FROM read_parquet()` into a WAL table, `TIMESTAMP(scet)`, no DEDUP. Three variants: **native** columns (daily partition); **Parquet** partitions (hourly, so all 24 convert; QuestDB's default codec LZ4_RAW); the same with **ZSTD** (`QDB_CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC`) |
| IoTDB | 2.0.12 standalone (ConfigNode and DataNode in one container, image defaults: 6.4 GB heap, 1.6 GB off-heap), table model, loaded by the new testbed `iotdb` adapter through the Python client's NumPy tablets (IoTDB has no server-side Parquet reader), `FLUSH` at the end. Telemetry: `channel_id` STRING tag, `time` = scet |
| Workload | All ten testbed queries, 4 runs each (run 0 cold in a fresh client process, the OS page cache not dropped), checked against the answer key; timings only for correct results. QuestDB and IoTDB run their own SQL dialects (`workload/sql/questdb/`, `workload/sql/iotdb/`) |
| Measured | Load time (until every row is visible), telemetry bytes on disk (allocated blocks), client peak RSS, and for the servers their container's memory and CPU from the cgroup |
| Code | [testbed/d8/](../testbed/d8/): `run_d8.sh`, `summarize.py`, `questdb_q01_probe.py`; round configs `testbed/rounds/d8-dense-*.toml`. The adapters are in lakehouse-testbed (`adapters/iotdb.py` new, `adapters/questdb.py` extended) |
| Raw results | [testbed/results/2026-12-18-d8/](../testbed/results/2026-12-18-d8/) |

## Run it

```bash
pip install -e '../lakehouse-testbed[dev,iotdb]' confluent-kafka boto3 duckdb==2.0.0 \
    duckdb-extension-{ducklake,httpfs,postgres-scanner}==2.0.0
ln -s <datasets dir> data          # QuestDB's copy root is this directory (the adapter's copy_root_host)
testbed generate --tier dense-day --out data/dense-day-s0 && testbed answers --data data/dense-day-s0
testbed/d8/run_d8.sh all           # lake, questdb, questdb-zstd, iotdb, questdb-probe; one side at a time
python testbed/d8/summarize.py results/d8 data/dense-day-s0
```

`run_d8.sh` wipes and recreates the QuestDB and IoTDB state directories under `$D8_DIR` (default `/home/user/d8`)
and resets the lake. On this sandbox the stack's image build needed the egress proxy's CA, added locally and not
committed, as in D0.

## The answer first

All [measured] on this box and synthetic data unless tagged.

1. **Our layout is the smallest on disk.** The dense day is **234.5 MB** in our day × packet zstd files. QuestDB:
   **8,004 MB** native (34× ours), 1,189 MB as LZ4 Parquet partitions, 514 MB as ZSTD Parquet partitions (2.2×).
   IoTDB's TsFiles: **495.5 MB** (2.1×). The testbed's own single file is 1,068 MB.
2. **Loading is slower into both databases.** Close-day wrote the day in **71 s** (2.96 M rows/s, writer peak
   1.3 GB). IoTDB took **244 s** through its Python client (0.86 M rows/s). QuestDB took **552–630 s**
   (0.33–0.38 M rows/s), almost all of it applying its write-ahead log, with the server's CPU busy for 1,389–2,494
   CPU-seconds.
3. **One-channel queries are faster on our files: Q01 by 13–66×, Q03 by 2–35×.** Warm medians:

   | | Q01, 6 h window (108,000 rows) | Q03, whole-day M4 rollup |
   |---|---|---|
   | Our layout, DuckLake catalog | **27.3 ms** | **25.7 ms** |
   | Our layout, static keys | 23.7 ms | 39.6 ms |
   | Testbed file, DuckDB | 41.4 ms | 82.7 ms |
   | QuestDB native | 816 ms | 60.0 ms |
   | QuestDB Parquet LZ4 / ZSTD | 1.41 s / 1.81 s | 509 ms / 892 ms |
   | IoTDB | 1.45 s (346 ms in its first warm run) | 326 ms |

4. **Every result was correct except in IoTDB.** Our two paths, the reference and the three QuestDB variants:
   **40 of 40** each. IoTDB: **34 of 40**. Q08 (passes joined to telemetry) failed every run with `There is not
   enough memory for Query` under the image's default memory settings, though it passed on the `tiny` tier; after
   two of those failures the next-but-one query (Q10, 1.3 s otherwise) hung until I cancelled it (341 s and 236 s),
   and Q01 ran 4× slower afterwards. IoTDB logged that it could not release the failed query's memory.
5. **Whole-day scans are where the databases fall furthest behind.** Sum of the ten warm medians: ours 7.3 s
   (catalog), 7.7 s (keys), reference 8.2 s; QuestDB 64 s native, 70 s and 83 s as Parquet; IoTDB 267 s for the nine it
   answered. Q05 (alarm counts over every sample) takes 2.5 s on our files, 28–33 s in QuestDB and 111 s in IoTDB.
6. **QuestDB's slow load is the input's order, not QuestDB.** The testbed's file is sorted by channel, so each
   channel's slice lands across the whole day and QuestDB merges it out of order. Building a second, time-ordered
   copy of the same 210.6 M rows inside QuestDB took **31 s**.
7. **QuestDB's slow Q01 is mostly the result's trip over HTTP JSON.** Looking the channel id up first cut Q01 from
   731 ms to **183 ms** in the probe; an indexed SYMBOL column did no better (189 ms) and added 1.8 GB on disk. The
   remaining 183 ms for 108,000 rows is more than our whole query [measured]; JSON serialisation is the likely cause
   [inference: not profiled].

## Results

### Side by side

From `summarize.py` (all [measured]; dense-day, seed 0; four runs per query; warm = median of runs 1–3):

| Stack | Stored as | Telemetry MB on disk | Load | Load rows/s | Checks | Q01 cold | Q01 warm | Q03 cold | Q03 warm | Ten queries, warm | Client peak RSS MB | Server RSS MB after | Server memory peak MB | Server CPU s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | testbed Parquet, 1 file (zstd, 643 row groups) | 1,067.8 | (files in place) | | 40/40 | 76.7 ms | 41.4 ms | 83.2 ms | 82.7 ms | 8.19 s | 341 | | | |
| lakehouse-catalog | our layout: day × packet Parquet (zstd), DuckLake | 234.5 | 71.1 s | 2,961,423 | 40/40 | 374 ms | 27.3 ms | 29.5 ms | 25.7 ms | 7.27 s | 1,341 | | | |
| lakehouse-keys | the same files by static key | 234.5 | (shared) | | 40/40 | 398 ms | 23.7 ms | 76.9 ms | 39.6 ms | 7.66 s | 662 | | | |
| questdb-native | QuestDB native columns, daily partition | 8,004.0 | 629.7 s | 334,471 | 40/40 | 2.19 s | 816 ms | 802 ms | 60.0 ms | 64.2 s | 217 | 782 | 13,436 | 1,389 |
| questdb-parquet | QuestDB Parquet partitions, hourly, LZ4_RAW | 1,188.7 | 552.2 s | 381,401 | 40/40 | 1.31 s | 1.41 s | 710 ms | 509 ms | 70.3 s | 226 | 933 | 13,082 | 2,494 |
| questdb-parquet-zstd | the same with ZSTD | 514.4 | 601.4 s | 350,179 | 40/40 | 1.82 s | 1.81 s | 840 ms | 892 ms | 82.7 s | 221 | 775 | 13,566 | 1,395 |
| iotdb | IoTDB TsFile | 495.5 | 243.4 s | 865,164 | 34/40 | 800 ms | 1.45 s | 573 ms | 326 ms | (Q08 failed) | 465 | 7,570 | 8,320 | 1,580 |

Notes on the columns:

- **Bytes** are allocated blocks of the telemetry only: our closed-day files from the catalog (plus 9.8 MB of
  rollups not counted), QuestDB's partitions as `table_partitions()` reports them, IoTDB's `datanode/data`
  directory. The servers keep more beside it: QuestDB's whole root was 1.9 GB with the LZ4 Parquet table (side
  tables preallocate), IoTDB's WAL and consensus a further 8.8 MB after `FLUSH`.
- **Load** for our stack is the testbed adapter's close-day of the day; the key path reads the same files. QuestDB's
  and IoTDB's load is the adapter's `load()` until every row is visible.
- **Client peak RSS** is the testbed process: for our catalog stack that includes the close-day writer; for the
  servers it is only the HTTP or RPC client. **Server memory peak** is the cgroup high-water mark, which includes
  page cache from QuestDB's memory-mapped files, so read it as "what the box must have free", not as heap.
- Cold runs start a fresh client process but do not drop the OS page cache, as in every testbed round.

All ten warm medians (seconds):

| | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 |
|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 0.027 | 0.040 | 0.026 | 1.10 | 2.51 | 0.071 | 0.051 | 0.085 | 3.29 | 0.068 |
| lakehouse-keys | 0.024 | 0.049 | 0.040 | 1.12 | 2.38 | 0.079 | 0.059 | 0.121 | 3.69 | 0.106 |
| duckdb-parquet | 0.041 | 0.051 | 0.083 | 2.24 | 2.86 | 0.110 | 0.075 | 0.123 | 2.46 | 0.150 |
| questdb-native | 0.816 | 0.274 | 0.060 | 2.23 | 33.3 | 2.66 | 2.59 | 5.90 | 10.4 | 6.05 |
| questdb-parquet | 1.41 | 0.392 | 0.509 | 3.96 | 27.6 | 3.70 | 3.93 | 8.37 | 12.1 | 8.34 |
| questdb-parquet-zstd | 1.81 | 0.431 | 0.892 | 5.21 | 31.6 | 4.60 | 4.79 | 9.91 | 13.2 | 10.2 |
| iotdb | 1.45 | 0.911 | 0.326 | 94.8 | 111 | 4.36 | 4.51 | ✗ | 47.6 | 1.27 (run 3 only) |

### QuestDB

- **Native storage is uncompressed.** 8,004 MB for 210.6 M rows is 38.0 bytes a row, exactly the six fixed-width
  columns (4 + 2 + 8 + 8 + 8 + 8 bytes) [arithmetic]. Open-source QuestDB compresses only by converting partitions to
  Parquet, and only partitions that are no longer the newest by default; a one-day table had to be partitioned by
  hour to convert at all (all 24 converted).
- **Its Parquet is not our Parquet.** A converted partition keeps QuestDB's row order, time first across all
  channels, in 100,000-row row groups. A one-channel read therefore decodes every row group of the window: Q01 got
  slower (816 ms → 1.41 s LZ4, 1.81 s ZSTD) and Q03, which reads the whole day, 8–15× slower (60 → 509 / 892 ms). Our
  files are ordered by channel within a packet, so a channel is a few row groups. The ZSTD files are 2.2× ours; the
  difference is the order (deltas of one channel's values compress well) [inference from the layouts].
- **Load is a log replay.** The rows are accepted in about a minute; making them visible applied 211 WAL
  transactions over the next 8–10 minutes, each one an out-of-order merge into the day, because the input is ordered
  by channel. The probe's `CREATE TABLE … AS SELECT` of the same rows in time order took 31 s. A loader that sorts by
  time first (or a feed that arrives in time order, as realtime does) would avoid most of this [inference]. The
  adapter's 600 s visibility wait, written for D5's tiny tier, was too short; D8 sets `visible_timeout_s = 3600`.
- **Q01 follow-up** (`questdb_q01_probe.py`, [results/…/questdb-q01-probe.json](../testbed/results/2026-12-18-d8/questdb-q01-probe.json)):

  | Q01 variant on the native table | Warm median | Cold | Correct |
  |---|---|---|---|
  | As in the round: `JOIN dictionary … WHERE name = …` | 731 ms | 962 ms | yes |
  | Channel id looked up first: `WHERE channel_id = 1` | 183 ms | 241 ms | yes |
  | Copy with `ch SYMBOL` + index, `WHERE ch = '1'` | 189 ms | 1.54 s | yes |

  The join costs about 550 ms because QuestDB filters the whole day before joining; the index buys nothing for a
  108,000-row result and costs 1.8 GB (9,782 MB vs 8,004 MB). The round keeps the join in Q01 because that is the
  query's meaning; Q03's port already looks the id up first.
- **Memory:** 0.6 GB idle (D5), 0.8–0.9 GB anonymous after the round, and a cgroup peak of 13.1–13.6 GB counting
  the page cache of its memory-mapped files on this 15.7 GB box.

### IoTDB

- **Compact, slow to scan.** TsFile, IoTDB's own columnar format with time-series encodings, held the day in
  495.5 MB, about 2.1× our files and half the testbed's single file. One-channel queries take 0.3–1.5 s; queries over
  every channel take 45–114 s (Q04, Q05, Q09).
- **One row per (tags, time).** IoTDB replaces a row whose channel and scet already exist. History is unique on
  (channel_id, scet), so the load kept every row (the adapter checks the count); a realtime feed with duplicates
  would be deduplicated on write, last write wins [doc, and the adapter's tiny-tier load]. That is the dedup D0 and
  D7 found missing in both table formats; IoTDB gets it from its data model, not from a setting.
- **Q08 needs more query memory than the default, and its failure leaks.** The range join of the contact plan to
  telemetry passed on `tiny` and failed on the dense day with `There is not enough memory for Query` in every run,
  in under a second. The server then logged `Errors occurred while attempting to release memory, potentially
  leading to resource leakage`; in runs 1 and 2, Q10 (a self-join on scet, 1.3 s in runs 0 and 3) hung with the
  server idle until I cancelled it with `KILL QUERY` after 341 s and 236 s, and Q01 went from 346 ms to 1.4–1.5 s.
  The first, interrupted attempt of this round showed the same Q08 failure. Raising IoTDB's query memory was not
  tried.
- **The server's default query timeout is 60 s.** The first run timed out Q04 at 60.0 s; the adapter now sends a
  per-query timeout (`query_timeout_s`, default 3600 s).
- **Loading goes through the client.** IoTDB cannot read Parquet on the server, so all 210.6 M rows went through
  Python and Thrift as NumPy tablets, one per Parquet row group, at 0.86 M rows/s. IoTDB's bulk path is loading
  TsFiles written elsewhere (`LOAD`), not tried.
- **Memory:** the image sizes its heap from the host (6.4 GB heap, 1.6 GB off-heap here); 7.6 GB anonymous memory after the round and an 8.3 GB cgroup peak, the most of any server here.

## What this means

All [inference] from one box and one synthetic day.

- **For [ADR 0002](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0002-storage-layout.md) (day ×
  packet files, sorted by channel):** neither database stores the history smaller or answers the display queries
  faster. The layout is what makes the difference: both QuestDB's Parquet and our files are zstd Parquet, and ours
  are 2.2× smaller (ZSTD) and 20–66× faster for one channel because they are ordered by channel.
- **A database's own Parquet is not a lake.** QuestDB's Parquet partitions sit inside its directory under its own
  names and order; the static keys (ADR 0001) and outside readers have no part in them. Reading them from DuckDB
  directly was not tried and is not something QuestDB supports as an interface [inference].
- **Where these databases might still earn a place** is the live edge, not the history: QuestDB as a hot store fed
  in time order (the research's suggestion), IoTDB for its write-time dedup. D8 did not test realtime ingest into
  either; D1 and D9 are where that belongs.
- **Load time matters for replay.** A replay rewrites a day. Our close-day does that in 71 s at mission density;
  QuestDB in 9–10 minutes for an unsorted day, IoTDB in about 4 minutes through its client.

## Not covered

| Piece | Why |
|---|---|
| Writing TsFiles directly with the Python `tsfile` library and reading one channel from them (the IoTDB page's demo idea) | Not run; IoTDB's own TsFiles give the bytes |
| IoTDB with more query memory, or IoTDB's `LOAD` of prepared TsFiles | Not run |
| QuestDB fed in time order (sorted load, or ILP/QWP from Kafka) | Only the 31 s in-database copy; the round used the testbed adapter's load |
| QuestDB over the PostgreSQL wire or Arrow (QWP) instead of HTTP JSON | Not run; would test the [inference] about Q01's 183 ms |
| More than one day, several seeds, lab link | One day, seed 0, one box |
| Realtime with duplicates into IoTDB or QuestDB DEDUP | Not run; noted for D1/D9 |
