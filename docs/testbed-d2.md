# Query interfaces from one client (demo D2)

**Synthetic data only.** Demo D2 in the wiki's `landscape/demo-candidates.md`: the testbed's ten queries (Q01–Q10)
through every way of reaching the same week of data, with each answer checked before its time counts. It puts
numbers under the second look at [ADR 0014](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0014-no-quack-read-only-sql.md)
(no central query server). It does not change that decision; the last section lists what the numbers say for it.

## What was run

One cloud container: 4 vCPU, 15.7 GB RAM, Linux 6.18, Docker 29.9, every server and every client on the same host.
lakehouse-testbed 0.2 (branch with the fronts, see its `docs/fronts.md`), model 1.0.0, tier `week` seed 0
(77.1 M rows, 163 channels, 7 days), DuckDB 2.0.0, pyarrow 26.0.1, ADBC drivers 1.13.0, `threads = 4` in every
DuckDB, client or server. 2026-12-17.

| Path | What the client runs | What serves it |
|---|---|---|
| `duckdb-parquet` | DuckDB in-process on the testbed's own files on local disk | (no server; the testbed reference) |
| `inproc-keys`, `inproc-catalog` | DuckDB in-process through `lakekit` (today's design): static keys, or the DuckLake catalog | Versity behind Apache; PostgreSQL catalog (the D0 stack) |
| `flightsql-front-*` | ADBC Flight SQL driver | The testbed's thin Flight SQL front (DuckDB 2.0 in a Python process) over: the testbed Parquet, our DuckLake catalog, our static keys, an Iceberg copy |
| `flightsql-gizmosql-parquet` | ADBC Flight SQL driver (same code) | GizmoSQL 1.42.5 (Docker, its own DuckDB 1.5.6) over the testbed Parquet |
| `quack-*` | DuckDB with `ATTACH 'quack:host:port'`, each query sent whole with `srv.query()` | DuckDB 2.0 Quack server over the testbed Parquet or our DuckLake catalog |
| `greptimedb-pgwire` | ADBC PostgreSQL driver | GreptimeDB 1.3.2 standalone (Docker), data loaded with `COPY FROM` Parquet |
| `arc-http-arrow` | HTTP POST, Arrow IPC response | Arc 26.09.4 built from source, loaded by demo D1's adapter (MessagePack), 18,543 Parquet files before compaction |
| `arc-http-arrow-compacted` | Same as `arc-http-arrow` | The same Arc after an hourly then a daily compaction: 28 `tlm` files, 412 MB (was 18,543 files, 956 MB) |
| `arc-flightsql-main` | ADBC Flight SQL driver (same code as the fronts) plus an `x-arc-database` call header | Arc built from unreleased `main` (commit 4f9f84e, 2026-12-16) with `[flight_sql] enabled = true`, on a copy of the same Arc data, compaction off |

`*-naivets` rows run the same SQL with `::TIMESTAMPTZ` removed, the rewrite the in-process D0 adapter already applies
(see "Findings"). Two scenarios: **direct** (no link emulation) and **link**: the round-1/2 lab link, 100 Mbit/s
each way shared by all traffic plus 1 ms each way per connection (2 ms RTT), between the client and whatever it talks
to: the store and catalog for in-process clients, the server for everything else. Servers sit next to their data.
Each path ran in a fresh process: one cold run, then three warm runs of all ten queries.

Raw rows, the harness report, the swap test, the access probes and the per-call costs are in
[testbed/results/2026-12-17-d2/](../testbed/results/2026-12-17-d2/).

## The answer first

All [measured] on this box and synthetic data unless tagged.

1. **Correct everywhere.** 1,320 of 1,320 harness checks (17 paths direct, 16 over the link) and 40 of 40 in the swap
   test matched the answer key. GreptimeDB got there only after all ten queries were rewritten; Arc after a type cast.
2. **A server hop costs milliseconds, not seconds.** With identical SQL on the same source and no link, the Flight
   SQL front added 8–20 ms to short queries and at most 46 ms (4 %) to full scans over in-process DuckDB, and the ten
   queries summed to 4.00 s through the front against 3.82 s in-process (our catalog). A bare `SELECT 1` costs 4.5 ms through Flight SQL, 4.7 ms through
   Quack, 1.7 ms through PostgreSQL wire and 1.5 ms through Arc's HTTP, against 0.4 ms in-process.
3. **Over the link the server wins every cold query that scans.** In-process DuckDB has to pull the Parquet bytes
   over 100 Mbit/s: Q04 (latest of every channel) took 7.1 s cold through the catalog and 4.4 s through static keys,
   against 0.54 s through the Flight SQL front beside the data. The ten queries cold: 13.2–13.5 s in-process, 4.1 s
   through the front. Warm, in-process wins back (4.1 s for ten) because DuckDB's file cache keeps the bytes in the
   client process, which helps one analyst repeating work, not the next analyst or the next process.
4. **Flight SQL let us swap the catalog and table format without touching the client.** One ADBC client, one URI,
   the same ten SQL texts; the server behind the URI was restarted on the testbed Parquet, our DuckLake catalog, our
   static keys and an Iceberg copy: 10 of 10 correct each time. What does change: speed (the Iceberg copy was
   fastest on full scans, our lake needs its timestamps typed as the SQL expects) and whatever the server exposes
   beyond the views.
5. **Quack runs every query twice.** A side-effect probe counted two executions per `srv.query()` call, and
   queries took 1.6–2× the Flight SQL front's time on the same source.
6. **A DuckDB-based server is not an access-control boundary by itself.** Our fronts confined clients to read-only
   SQL and the dataset's own files, yet a client could still read every table of the attached catalog (not just the
   views), any object in the lake bucket, and run SQL on the catalog database as `lake_reader` through
   `postgres_query()`. GizmoSQL's defaults let a client create tables, write files and read server files.
7. **Owning-the-storage products cost a rewrite and are slower on this workload.** GreptimeDB needed 55 of 65 SQL
   lines changed (one of ten queries ran unchanged) and a reshaped dictionary, and summed to 25.5 s for the ten;
   Arc summed to 34.1 s with a floor of about 1.1 s per query before compaction, and 22.6 s after it (Q01 44 ms; full scans still 3–5× DuckDB on our files). Both, unlike the fronts, hold
   their own copy of the data.

## Correctness

| What | Checks |
|---|---|
| Direct, 15 paths × 10 queries × 4 runs | 600 of 600 [measured] |
| Link, 14 paths × 10 queries × 4 runs (the local-disk reference has no link) | 560 of 560 [measured] |
| Arc Flight SQL (unreleased main) and Arc after compaction, direct and link, 10 queries × 4 runs each | 160 of 160 [measured] |
| Swap test, 4 sources × 10 queries behind one client | 40 of 40 [measured, `swap.json`] |

The first link attempt used toxiproxy's bandwidth limit, which is per TCP connection: DuckDB's parallel range reads
got 266 Mbit/s through a "100 Mbit/s" link. Those rows were discarded. The link used here is one htb class per
direction on the loopback for all link ports (measured 98.7 Mbit/s for a 30.8 MB read), with latency still from
toxiproxy. Earlier rounds that emulated bandwidth per connection would have flattered multi-connection readers.

## Query times

Median of the three warm runs unless marked cold; milliseconds; every cell passed its check.

### Direct (no link), warm

| Path | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | Sum |
|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet (reference) | 27 | 34 | 61 | 1,025 | 1,407 | 96 | 69 | 142 | 1,288 | 136 | 4,285 |
| inproc-keys | 12 | 22 | 54 | 499 | 1,156 | 116 | 80 | 168 | 1,730 | 115 | 3,954 |
| inproc-catalog | 20 | 27 | 41 | 495 | 1,173 | 84 | 56 | 120 | 1,725 | 80 | 3,823 |
| flightsql-front-parquet | 35 | 44 | 62 | 1,034 | 1,399 | 107 | 70 | 144 | 1,252 | 130 | 4,278 |
| flightsql-gizmosql-parquet | 31 | 33 | 71 | 1,179 | 1,823 | 98 | 73 | 194 | 2,799 | 121 | 6,422 |
| flightsql-front-iceberg | 27 | 33 | 62 | 542 | 1,222 | 109 | 74 | 163 | 1,121 | 130 | 3,484 |
| flightsql-front-catalog | 59 | 132 | 77 | 2,653 | 1,191 | 95 | 72 | 130 | 1,730 | 116 | 6,255 |
| flightsql-front-catalog-naivets | 34 | 40 | 49 | 538 | 1,219 | 97 | 71 | 132 | 1,723 | 100 | 4,001 |
| flightsql-front-keys | 92 | 162 | 100 | 2,671 | 1,133 | 122 | 98 | 178 | 1,752 | 145 | 6,454 |
| flightsql-front-keys-naivets | 60 | 71 | 76 | 517 | 1,147 | 119 | 92 | 171 | 1,727 | 125 | 4,106 |
| quack-parquet | 57 | 71 | 119 | 2,036 | 2,737 | 180 | 124 | 288 | 2,467 | 228 | 8,306 |
| quack-catalog | 85 | 256 | 107 | 5,216 | 2,325 | 165 | 112 | 236 | 3,389 | 201 | 12,091 |
| quack-catalog-naivets | 44 | 52 | 66 | 988 | 2,441 | 171 | 123 | 241 | 3,430 | 163 | 7,720 |
| greptimedb-pgwire | 117 | 64 | 2,063 | 2,907 | 3,669 | 2,072 | 2,446 | 5,537 | 2,790 | 3,833 | 25,497 |
| arc-http-arrow | 1,136 | 1,104 | 1,161 | 3,450 | 4,768 | 1,148 | 1,199 | 7,069 | 5,953 | 7,096 | 34,084 |
| arc-http-arrow-compacted | 44 | 28 | 466 | 2,136 | 3,817 | 415 | 400 | 5,610 | 4,343 | 5,354 | 22,613 |
| arc-flightsql-main | 1,421 | 1,375 | 1,348 | 3,663 | 4,933 | 1,309 | 1,329 | 7,021 | 5,936 | 7,058 | 35,393 |

### Over the emulated link, cold (first run in a fresh client process)

| Path | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | Sum |
|---|---|---|---|---|---|---|---|---|---|---|---|
| inproc-keys | 781 | 178 | 3,699 | 4,398 | 1,786 | 121 | 93 | 276 | 1,740 | 119 | 13,193 |
| inproc-catalog | 797 | 232 | 680 | 7,131 | 2,171 | 151 | 113 | 221 | 1,846 | 171 | 13,513 |
| flightsql-front-parquet | 93 | 109 | 119 | 1,020 | 1,525 | 112 | 88 | 168 | 1,278 | 138 | 4,651 |
| flightsql-gizmosql-parquet | 82 | 99 | 157 | 1,372 | 1,865 | 110 | 83 | 200 | 2,847 | 138 | 6,954 |
| flightsql-front-iceberg | 91 | 111 | 125 | 589 | 1,255 | 134 | 106 | 185 | 1,153 | 147 | 3,895 |
| flightsql-front-catalog-naivets | 103 | 98 | 98 | 540 | 1,157 | 110 | 76 | 129 | 1,697 | 94 | 4,102 |
| flightsql-front-keys-naivets | 110 | 126 | 120 | 528 | 1,138 | 136 | 116 | 188 | 1,726 | 135 | 4,322 |
| quack-catalog-naivets | 142 | 160 | 161 | 960 | 2,312 | 170 | 119 | 241 | 3,341 | 165 | 7,770 |
| greptimedb-pgwire | 221 | 132 | 2,178 | 2,803 | 4,115 | 1,906 | 2,754 | 5,628 | 2,869 | 3,707 | 26,313 |
| arc-http-arrow | 1,174 | 1,220 | 1,270 | 4,892 | 6,152 | 1,167 | 1,178 | 8,225 | 5,876 | 7,042 | 38,195 |
| arc-http-arrow-compacted | 81 | 85 | 496 | 2,051 | 3,688 | 405 | 382 | 5,509 | 4,485 | 5,367 | 22,549 |
| arc-flightsql-main | 1,324 | 1,379 | 1,385 | 3,625 | 4,934 | 1,482 | 1,439 | 9,122 | 6,000 | 6,985 | 37,675 |

### Over the emulated link, warm

| Path | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | Sum |
|---|---|---|---|---|---|---|---|---|---|---|---|
| inproc-keys | 15 | 28 | 63 | 532 | 1,129 | 130 | 94 | 233 | 1,723 | 120 | 4,066 |
| inproc-catalog | 84 | 86 | 94 | 567 | 1,254 | 149 | 115 | 212 | 1,728 | 156 | 4,445 |
| flightsql-front-parquet | 86 | 109 | 120 | 1,044 | 1,385 | 112 | 79 | 158 | 1,247 | 144 | 4,483 |
| flightsql-front-iceberg | 78 | 102 | 130 | 579 | 1,289 | 126 | 89 | 190 | 1,161 | 147 | 3,892 |
| flightsql-front-catalog-naivets | 74 | 101 | 95 | 523 | 1,175 | 108 | 83 | 133 | 1,703 | 95 | 4,089 |
| flightsql-front-keys-naivets | 106 | 129 | 123 | 522 | 1,163 | 128 | 100 | 184 | 1,725 | 131 | 4,312 |
| quack-catalog-naivets | 131 | 160 | 169 | 1,022 | 2,340 | 183 | 127 | 258 | 3,426 | 172 | 7,989 |
| greptimedb-pgwire | 168 | 134 | 2,183 | 2,795 | 3,951 | 2,277 | 2,398 | 5,469 | 2,843 | 4,111 | 26,330 |
| arc-http-arrow | 1,155 | 1,180 | 1,227 | 3,466 | 4,847 | 1,162 | 1,135 | 6,890 | 5,786 | 6,987 | 33,834 |
| arc-http-arrow-compacted | 93 | 81 | 540 | 2,079 | 3,690 | 423 | 407 | 5,422 | 4,358 | 5,197 | 22,290 |
| arc-flightsql-main | 1,428 | 1,412 | 1,398 | 3,699 | 5,209 | 1,536 | 1,516 | 7,317 | 6,087 | 7,280 | 36,885 |

The paths that ran unchanged SQL against our lake over the link (`flightsql-front-catalog`, `-keys`, `quack-catalog`,
`quack-parquet`) are in the raw rows and the report; they repeat the direct pattern plus the link.

### Fixed cost of one call (`SELECT 1`, median of 30 after 5 warm-ups)

| Interface | Direct | Over the link | Round trips implied by the link cost [arithmetic] |
|---|---|---|---|
| In-process DuckDB | 0.4 ms | (no hop) | 0 |
| Flight SQL, testbed front (ADBC prepares every statement) | 4.5 ms | 15.3 ms | about 5 |
| Flight SQL, GizmoSQL | 4.3 ms | 15.1 ms | about 5 |
| Quack | 4.7 ms | 12.4 ms | about 4 |
| PostgreSQL wire, GreptimeDB | 1.7 ms | 9.9 ms | about 4 |
| HTTP Arrow, Arc | 1.5 ms | 4.0 ms | about 1 |

[measured, `hop_overhead.json`]. The link cost per call is set by how chatty the protocol is, not by bandwidth: ADBC's
Flight SQL driver does create-prepared-statement, GetFlightInfo, DoGet and close for each query. Over a real WAN
with 30–50 ms RTT that would be 150–250 ms before any data [inference].

## What the client had to change, per backend

| Backend | Client code (connect) | SQL | Data model |
|---|---|---|---|
| In-process (today) | `lakekit.connect()` | Reference SQL with `::TIMESTAMPTZ` removed; Q01/Q02 through `telem()`/`chan()` on keys | Ours |
| Quack | `duckdb.connect(); LOAD quack; ATTACH 'quack:host:port' AS srv (TOKEN ...)`; each query wrapped in `srv.query($q$...$q$)` | Unchanged (DuckDB dialect) | Whatever the server's views expose |
| Flight SQL, any server | `adbc_driver_flightsql.dbapi.connect(uri, db_kwargs={username, password})` | Unchanged against all four sources and GizmoSQL | Whatever the server's views expose |
| GreptimeDB | `adbc_driver_postgresql.dbapi.connect(uri)` | All 10 rewritten (`workload/sql/greptimedb/`): 55 of 65 lines changed; only Q09 ran unchanged. No `epoch_ms`, `arg_max`, `GROUP BY ALL`, `USING`, bare `FILTER (...)`, `//`; Q05 restructured after the direct translation ran out of query memory | A TIME INDEX on every table; the dictionary's list columns moved to a side table; `name`, `type`, `raw` quoted in DDL; data copied in (53 s for the week) |
| Arc | HTTP POST with an `x-arc-database` header and Arrow IPC decode; or, on unreleased `main`, the same ADBC Flight SQL client with an `x-arc-database` call header. Every query wrapped in CTEs mapping measurements to the schema | Otherwise unchanged (DuckDB); `read_parquet()` forbidden | Measurements instead of tables; data copied in (37 s for the week); `eu` needed a cast (below) |

The Flight SQL and Quack rows are a few lines of standard client code that do not know which engine, catalog or table
format is behind them. The GreptimeDB and Arc rows are the cost of a product that owns its storage and its dialect.

## What a central server costs

| Cost | Measured here |
|---|---|
| Latency per query | +8 to +20 ms on short queries and up to +46 ms on full scans with no link; about +11 ms fixed per call over a 2 ms RTT link (Flight SQL) [measured]. Small next to Q04–Q09, visible on Q01/Q02 |
| Server memory | Flight SQL / Quack fronts 0.32–0.49 GB peak after the rounds; GizmoSQL 0.12 GB at rest; GreptimeDB 2.6–2.8 GB; Arc 1.3 GB at rest, 4.5–4.8 GB peak during the rounds [measured, VmHWM and `docker stats`] |
| Client memory | Remote clients 0.17–0.24 GB peak; in-process clients 0.55–0.56 GB (they do the scan) [measured, harness `peak_rss_mb`] |
| Connect | 0.2–0.35 s for a Flight SQL or Quack client against 0.53–0.78 s for `lakekit.connect()` (catalog attach, dictionary, day listing), which moves into the server [measured, harness load phase] |
| Credentials | The server holds the S3 and catalog credentials; clients hold only a front credential. Today every analyst holds scoped S3 keys ([ADR 0015](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0015-auth-sso-and-scoped-keys.md)) |
| Deployment | One more long-running process per source (ours: `python -m lakehouse_testbed.frontends.serve`, 0.24–0.65 s to start) or a container (GizmoSQL); TLS, users and audit are on top of that and were not set up here |
| Access control | Has to live in the server, and DuckDB does not provide it: see the next table |

### What a client of each server could reach (`access.json`)

| Probe | Our Flight SQL front → our catalog | Quack (SELECT-only callback) → our catalog | GizmoSQL 1.42.5 defaults |
|---|---|---|---|
| Read the published views | Allowed | Allowed | Allowed |
| Read catalog tables directly, and DuckLake metadata (file paths) | Allowed | Allowed | (no catalog attached) |
| Read any object in the lake bucket by path | Allowed | Allowed | (no S3) |
| Run SQL on the catalog PostgreSQL as `lake_reader` (`postgres_query`) | Allowed | Allowed | (none) |
| List secret names | Allowed (values redacted) | Allowed | Allowed |
| Read a server file | Refused (lockdown) | Refused (lockdown) | Allowed (`/etc/hostname`; `/etc/passwd` was refused) |
| SET, CREATE, COPY TO, ATTACH, INSTALL | Refused (front) | Refused (callback) | Allowed |

[measured, one fresh connection per probe]. Locking a DuckDB server down took three layers: refuse non-SELECT
statements, `allowed_directories` plus `enable_external_access = false` plus `lock_configuration`, and starting Quack
before the lock (it reads the secrets directory). Per-table or per-channel rules, and per-user identity from SSO,
would still have to be written: DuckDB's SQL surface reaches past any view. That matches round 4's finding that no
open Flight SQL server enforces per-dataset rules [measured, round 4].

## Swap test: what stays unchanged if the catalog changes

One process, one ADBC Flight SQL connection string (`grpc://127.0.0.1:32099`), the reference SQL as text. Between
passes the server on that port was restarted on another source (`testbed/d2/swap_test.py`):

| Source behind the same URI | Correct | Q01 | Q04 | Q05 | Q09 | Server start |
|---|---|---|---|---|---|---|
| Testbed Parquet files | 10/10 | 34 ms | 1,053 ms | 1,437 ms | 1,214 ms | 0.24 s |
| Our DuckLake catalog (PostgreSQL + Versity via Apache) | 10/10 | 46 ms | 2,601 ms | 1,245 ms | 1,706 ms | 0.65 s |
| Our static keys (no catalog for telemetry) | 10/10 | 76 ms | 2,615 ms | 1,134 ms | 1,796 ms | 0.56 s |
| Iceberg copy (PyIceberg-written, DuckDB `iceberg` extension) | 10/10 | 23 ms | 539 ms | 1,210 ms | 1,089 ms | 0.39 s |

[measured, warm pass, `swap.json`]. **Unchanged for the client:** connection code, credentials, SQL text, result
schema and answers. **Changed only in the server:** the source function (a few lines each in
`lakehouse_testbed.frontends` and `lake/d2_sources.py`). **Not hidden:** performance characteristics of the source
(our lake stores naive UTC timestamps, so the TIMESTAMPTZ constants in the reference SQL stop pushdown and Q04 is
5× slower until the server or the SQL accounts for it), and everything the source attaches beyond the views.

The same holds across servers: the identical ADBC client ran against GizmoSQL with no change. It does not hold for
GreptimeDB (PostgreSQL wire, different dialect) or Arc (its own HTTP API), whose clients and SQL differ.

## Findings

| Finding | Evidence | Consequence |
|---|---|---|
| Quack executes each query twice (once to bind, once to fetch) | A side-effect UDF counted 2 calls per `srv.query()` and per `quack_query()` (`testbed/d2/quack_twice.py`); queries 1.6–2× the Flight SQL front [measured] | Halves a Quack server's throughput; worth reporting upstream before relying on Quack |
| TIMESTAMPTZ constants against naive-UTC columns stop DuckDB's filter pushdown | Q04 2.65 s vs 0.54 s on our catalog with and without `::TIMESTAMPTZ`; Q02 132 vs 40 ms [measured] | A front over our lake should expose `scet` the way clients will filter it, or clients keep the D0 rewrite. Same answers either way |
| Arc's Flight SQL listener is on unreleased `main` only | v26.09.4 has no `flight_sql` config key or gRPC server [doc, source]; `main` at 4f9f84e (2026-12-16) has `[flight_sql]`, and the same ADBC client used for the fronts ran Q01–Q10 against it, 80 of 80 correct, about as fast as Arc's HTTP API (35.4 s vs 34.1 s for ten, direct) [measured] | The wiki's arc.md said released Arc had it (corrected). Once released, Arc joins the Flight SQL group for connection code, but its SQL still needs the measurement CTEs |
| Arc writes `eu` as a string column in any flush where every `eu` is null | 63 of 18,543 files; DuckDB's union then makes `eu` VARCHAR and 5 queries failed until cast [measured] | Fixed in D1's adapter (cast on read) |
| GreptimeDB ran out of memory on the direct translation of Q05 | Killed at 10 GB without a pool limit; "Resources exhausted" with a 6 GB pool; restructured Q05 ran in 3.7 s [measured] | Ad-hoc SQL on a TSDB needs care with joins on the sample table |
| GizmoSQL's defaults accept writes and server file reads | Probes above [measured]; its `--readonly` flag was not tried | Needs hardening before use |
| Arc's compaction is what makes it usable for reads | 18,543 → 28 `tlm` files: Q01 1,136 → 44 ms, ten queries 34.1 → 22.6 s, same answers. Compaction rewrote every file path [measured] | Arc's query numbers depend on compaction having run; its paths are not stable, as the wiki's arc.md says for static keys |
| Per-connection bandwidth limits flatter parallel readers | 266 vs 98.7 Mbit/s [measured] | Emulate the lab link as a shared pipe |

## For the ADR 0014 discussion

[inference] from the above, for the person deciding; the decision is unchanged here.

- **Overhead is not the argument against a server.** A Flight SQL front costs milliseconds per query and on a
  100 Mbit/s link it is 3× faster than in-process DuckDB on cold work, because results are smaller than the files
  they come from. In-process wins on the second run of the same work in the same process and needs no server.
- **Flight SQL is the interface that makes the catalog and table format swappable for clients**, demonstrated here
  across DuckLake, static keys, Iceberg and plain files and across two Flight SQL servers. Quack gives the same
  hiding but only to DuckDB clients, and currently at 2× the server work.
- **The unsolved part is still access control.** Read-only and file lockdown are a few lines; channel- or
  table-level rules and per-user identity are not available in any DuckDB-based server tested, including ours.
  Static keys plus scoped S3 credentials (ADR 0015) enforce at the store, which a server cannot bypass.
- **A middle path the numbers allow**: keep in-process reads as the contract, and add a read-only Flight SQL front
  for clients on the far side of a slow link or without S3 credentials, exposing only curated views, with the
  catalog database out of its reach (no `postgres_query`, a catalog role limited to the views' tables).

## Reproduce

```bash
./lake.sh d0-up                                                         # then load the week tier as in docs/testbed.md
PYTHONPATH=lake testbed round --config testbed/rounds/d0-history-week.toml
python testbed/d2/make_iceberg_copy.py data/week-s0 data/iceberg-week-s0  # 15 s for the week
../lakehouse-testbed/stacks/greptimedb/run.sh data/                      # GreptimeDB; the greptimedb adapter loads it
../lakehouse-testbed/stacks/arc/run.sh                                   # Arc (D1); the arc-read adapter loads it
testbed/d2/up.sh data/week-s0 data/iceberg-week-s0                       # fronts, GizmoSQL, the link
PYTHONPATH=lake testbed round --config testbed/rounds/d2-week-direct.toml
PYTHONPATH=lake testbed round --config testbed/rounds/d2-week-direct-naivets.toml
PG_PORT=15433 S3_READ_ENDPOINT=127.0.0.1:18080 PYTHONPATH=lake testbed round --config testbed/rounds/d2-week-link.toml
PYTHONPATH=lake testbed round --config testbed/rounds/d2-week-arc-flightsql-direct.toml  # Arc built from main, [flight_sql] on
python testbed/d2/arc_compact.py <arc data dir>                         # hourly, then daily compaction
PYTHONPATH=lake testbed round --config testbed/rounds/d2-week-arc-compacted-direct.toml
PYTHONPATH=lake python testbed/d2/swap_test.py data/week-s0 data/iceberg-week-s0
python testbed/d2/probe_access.py; python testbed/d2/hop_overhead.py
marimo edit notebooks/marimo/d2_query_interfaces.py                      # the same comparison, interactively
```

On this sandbox the images were built with the sandbox's TLS proxy CA added in a local copy of the Dockerfiles (not
committed), and toxiproxy and Arc were built from source with Go because their images are on ghcr.io.

## Not covered

| Piece | Why |
|---|---|
| InfluxDB 3 Core, Dremio, a DataFusion-based front | Time; the Flight SQL client is the same, so each is a server to stand up, not client work |
| TLS, SSO and per-user rules on any front | The access probes show the gap; building it is a design task |
| Concurrent clients against one server | Not in this workload; D3 covers parallel DuckDB workers |
| Real WAN latencies (30–50 ms RTT) | Only the lab link; the per-call round trips above give the arithmetic |
| Dense-day and longer tiers | Week only |
