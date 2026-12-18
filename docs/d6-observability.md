# Observable ingest with OpenTelemetry (demo D6)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3 or the lab link. This
is demo D6 from the wiki's `landscape/demo-candidates.md`: the OpenTelemetry SDK in the producer (the testbed's Kafka
feeder), in `lakectl` and in Dagster; one Collector with the `kafkametrics` receiver; three backends side by side
(VictoriaMetrics + Grafana, [duckdb-otlp](https://github.com/smithclay/duckdb-otlp) into a **separate** DuckLake, and
[OpenObserve](https://github.com/openobserve/openobserve)); one replay traced from producer to catalog commit. It runs
on the D0 baseline in [testbed.md](testbed.md) and reuses the D1 drain ([d1-ingest.md](d1-ingest.md)).

## Answer first

1. **One OTel pipeline answers "received, written, dropped, behind" for the writer, and the backend is a config
   choice.** Over the second full pass, all three backends returned identical answers from the same Collector:
   49,570,543 rows sent by the feeder, 49,570,543 received and 49,570,543 written by `lakectl`, 3 frames parked for
   an unknown layout (all decoded on the next loop), 0 delivery errors, 0 commit conflicts, at most 329,400 messages
   behind [measured]. The Collector's own counters show every span and metric point sent to all three exporters with
   none failed [measured]. Changing or adding a backend is an edit to the Collector's exporter block; no service
   changed.
2. **The cost is small.** Draining an 11 M-row day backlog, OTel on cost `lakectl` 5.1 % more CPU (1.295 → 1.362 µs
   per row) and 4.2 % of its rows/s (568,700 → 544,700), three runs each; at the paced 100× rate the realtime lag
   (26 s p50, 60 s max) and correctness (10/10) were the same on and off [measured]. That is about 0.1 s of CPU per
   minute batch [arithmetic]. The Collector used 0.18 % of a core and 64 MB [measured]. The trace header on every
   frame adds 66 bytes before compression but **4.1 %** to the topic on disk after Kafka's zstd (2.1 bytes a frame)
   [measured].
3. **`kafkametrics` cannot see our consumers' lag as designed.** `lakectl` keeps its Kafka offsets in the catalog,
   in the same commit as its files (ADR 0007), and never commits them to Kafka; `live-edge` does not commit either. So
   the receiver saw topic offsets but no consumer group [measured]. With `LAKECTL_KAFKA_COMMIT=1` (new: copy the
   offset to Kafka after the catalog commit, for monitoring only) it reported lag per partition, peaking at 43,690
   messages where `lakectl`'s own gauge peaked at 49,980; the two sample at different moments of a saw-tooth
   [measured]. Either way works; the writer's own gauge needs no Kafka change.
4. **One replay was followed end to end in one trace**: 41 spans across the feeder and `lakectl`, from 30 producer
   spans through the writer's batch, Parquet write and catalog commit, to the replay file, close-day's stages and its
   commit; the interval ended with exactly the dataset's 229,500 rows [measured].
5. **The backends differ in cost and shape, not in answers.** VictoriaMetrics + VictoriaTraces + Grafana used the
   least (about 0.9 % of a core and 280 MB in four processes) and answered in 1 ms; OpenObserve is one process at
   0.4 % of a core but the most memory (505 MB) and answered in 10 ms; duckdb-otlp used the most CPU (1.8 % of a core,
   sealing a DuckLake commit about every 8 s) and answered over Quack in 21 ms [measured]. duckdb-otlp expired its own
   snapshots after 15 minutes and compacted every 5 minutes, exactly the maintenance the [lake contract] forbids on
   telemetry tables: it must never point at the lake's catalog [measured, doc].
6. **Dagster has no OpenTelemetry export.** Dagster 1.13.32 ships no OTel code or dependency [measured: package
   search]. A 60-line run-status sensor (`pipelines/orchestration/otel_runs.py`) turns each finished run into a span
   with a child per step and three metrics; tested on a succeeding and a failing run [measured]. It is not yet
   exercised under the Dagster daemon, which runs sensors in production [inference].
7. **The instrumentation itself needs watching.** In the first pass, the lag gauge's callback asked the Kafka consumer
   for the topic end from the SDK's export thread; librdkafka blocked that call behind `consume()`, which hung every
   later metric export of that writer, silently [measured: thread dump]. The Collector cannot see a sender that never
   sends. Fixed in this branch (the consuming thread reads the topic end every 5 s); the first pass's drains were
   re-run. An alert on a missing series (`absent_over_time`) is the general guard [inference].

## What ran, and where

| | |
|---|---|
| Box | One cloud container, 4 vCPU, 15.7 GB RAM, Docker 29.9; everything on one host, no link emulation (the D0 box type) |
| Data | lakehouse-testbed 0.2 + this branch's `TESTBED_OTEL`, model 1.1.0, seed 0: `tiny` (6 h, 2.75 M rows) for paced runs and the replay drill, `day` (11.0 M rows) for drains |
| Stack | This repository as in D0 (`./lake.sh d0-up`), DuckDB 2.0.0, DuckLake on PostgreSQL 18, Kafka 4.1.0; 60 s batch timer for paced runs, 5 s and 2 M-row batches for drains (as D1) |
| SDKs | opentelemetry-python 1.46.2 (SDK and OTLP/HTTP exporter) in the feeder and in the lake image; metrics every 10 s (2 s in the four-worker drain) |
| Collector | opentelemetry-collector-contrib 0.167.0: `otlp` and `kafka_metrics` receivers, `memory_limiter` and `batch`, three `otlp_http` exporters; host network; 42 lines of config ([`testbed/d6/collector.yaml`](../testbed/d6/collector.yaml)) |
| Backend A | VictoriaMetrics 1.132.0 (`-opentelemetry.usePrometheusNaming`), VictoriaLogs 1.56.0, VictoriaTraces 0.13.0, Grafana 12.3.1 with a provisioned dashboard |
| Backend B | duckdb-otlp 0.10.0 (MIT), mode `local-ducklake`: its own DuckDB-file catalog and Parquet files in its own volume, Quack endpoint for SQL. Run from the release binary in a local container image ([`build_duckdb_otlp.sh`](../testbed/d6/build_duckdb_otlp.sh)): its ghcr.io image and DuckDB's extension site are not reachable from this sandbox, so the extensions come from their PyPI wheels |
| Backend C | OpenObserve 1.2.0 (AGPL-3.0), one container, local disk, vendor telemetry off |
| Harness | `testbed round` for paced runs, `testbed/d1/drain.py` for drains, `testbed/d6/replay_trace.py`, `header_bytes.py`, `four_questions.py`, `sample.py` (backend CPU and memory from cgroups) |

The side-stack is a separate Compose project ([`testbed/d6/compose.yml`](../testbed/d6/compose.yml)), so
`./lake.sh reset` between runs never touched it. OTel is switched per run: the overlay
[`compose.lake-otel.yml`](../testbed/d6/compose.lake-otel.yml) in `COMPOSE_FILE` gives `lakectl` (and Dagster) an
endpoint, and `TESTBED_OTEL=1` turns on the feeder's. `testbed/d6/run_d6.sh` runs everything. Raw results:
[`testbed/results/2026-12-18-d6/`](../testbed/results/2026-12-18-d6/).

```mermaid
flowchart LR
  F["testbed feeder<br/>(producer)"] -- "frames + traceparent" --> K[(Kafka tlm.rt)]
  K --> W["lakectl ingest<br/>(one per partition)"]
  W --> L[(DuckLake: the lake)]
  H["harness: replay file<br/>close-day"] --> L
  D["Dagster<br/>run-status sensor"]
  F & W & H & D -- OTLP/HTTP --> C["one Collector<br/>+ kafka_metrics"]
  K -. "offsets, group lag" .-> C
  C --> A["VictoriaMetrics / Traces<br/>+ Grafana"]
  C --> B["duckdb-otlp<br/>separate DuckLake"]
  C --> O["OpenObserve"]
```

## What each service emits

All [measured] in the backends; names use the OTel messaging conventions where they exist (still Development status)
and a `lake.` or `testbed.` prefix otherwise. Every writer metric carries `messaging.destination.partition.id`.

| Question | Metric | From |
|---|---|---|
| Sent | `testbed.feed.frames_sent`, `rows_sent`, `bytes_sent`, `buffer_waits` | feeder |
| Received | `lake.ingest.frames_received`, `lake.ingest.rows_received` | `lakectl` |
| Written | `lake.ingest.rows_written`, `files_written`, `batches`; `lake.close_day.rows`, `days` | `lakectl`, close-day |
| Dropped or held | `testbed.feed.delivery_errors` (failed deliveries only, so the happy path costs nothing); `lake.ingest.frames_parked` (unknown layout; frames are held, never dropped); `lake.catalog.commit_conflicts` | feeder, `lakectl` |
| Behind | `lake.ingest.lag` (messages between last committed offset and topic end), `lake.ingest.since_commit` (s), `lake.ingest.parked` (now); `kafka.consumer_group.lag` when offsets are copied to Kafka | `lakectl`, Collector |
| How long | `lake.ingest.write.duration`, `lake.catalog.commit.duration`, `lake.ingest.batch.rows`, `lake.close_day.duration`, `lake.pipeline.run.duration` (histograms) | `lakectl`, close-day, Dagster |
| Pipeline runs | `lake.pipeline.runs`, `lake.pipeline.step_failures` by job and status | Dagster sensor |

Spans: the feeder's `publish tlm.rt` (PRODUCER, one per chunk of frames, its `traceparent` in every frame's Kafka
headers); `lakectl`'s `process tlm.rt` (CONSUMER, one per batch, continuing the first producer context in the batch and
linking up to 63 others) with children `write live batch` and `catalog commit`; the adapter's `replay file` with
`close day` and its stages `stage replay and live rows`, `write day files and commit` → `catalog commit`,
`remove live batches`, `verify static keys`; Dagster's `run <job>` with a `step <key>` per step.

Everything is off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set ([`lake/lakecore/otel.py`](../lake/lakecore/otel.py));
with it unset the helpers are no-ops and the writer's output is unchanged (the off runs above are that path).

![Grafana dashboard over VictoriaMetrics for the second pass: received vs written, behind, held, commit time, close-day, Kafka offsets](../testbed/results/2026-12-18-d6/grafana-lake-pipeline.png)

## 1. Overhead

### Draining a backlog (day tier, 11,016,000 rows, one writer)

| Run | Drain s | Rows/s | Writer CPU s | CPU µs/row | Commits | Commit s p50 | Peak MB |
|---|---|---|---|---|---|---|---|
| OTel off, run 1 | 19.2 | 573,565 | 14.15 | 1.285 | 6 | 0.035 | 834 |
| OTel off, run 2 | 19.2 | 573,459 | 14.32 | 1.300 | 6 | 0.038 | 840 |
| OTel off, run 3 | 19.7 | 559,042 | 14.34 | 1.302 | 6 | 0.041 | 975 |
| OTel on, run 1 | 20.4 | 539,410 | 15.30 | 1.389 | 6 | 0.035 | 1,033 |
| OTel on, run 2 | 20.4 | 540,863 | 14.75 | 1.339 | 6 | 0.036 | 862 |
| OTel on, run 3 | 19.9 | 553,705 | 14.95 | 1.357 | 6 | 0.034 | 862 |
| **Mean off → on** | 19.4 → 20.2 | 568,689 → 544,659 (−4.2 %) | 14.27 → 15.00 (+5.1 %) | 1.295 → 1.362 | | | 883 → 919 |

[measured], alternating off and on, each on a freshly reset stack; the CPU spread within a setting was 0.1–0.27 s
(one standard deviation). The extra 0.73 s over 6 batches is about 0.12 s per batch [arithmetic]. Commit time did not
change.

### Paced at 100× (tiny tier, 2.75 M rows fed twice, 60 s timer)

| Run | Ingest rows/s | Lag p50 / max s | Checks | Writer CPU s | Writer peak MB |
|---|---|---|---|---|---|
| OTel off | 11,389 | 26 / 61 | 10/10 | 30.2 | 358 |
| OTel on | 11,388 | 26 / 60 | 10/10 | 31.2 | 364 |
| OTel on, `replay` profile, offsets also to Kafka | 10,414 | 26 / 60 | 10/10 realtime, 20/20 after replay | 36.1 | 739 (close-day) |

[measured], one run each. +1.0 s of writer CPU over 8 batches is 0.13 s per batch, the same as in the drains
[arithmetic]. The replay run's extra CPU and memory are close-day, which the clean runs do not do.

### Trace headers on the wire

The tiny tier fed twice into two fresh topics, without and with a `traceparent` header on every frame
(`testbed/d6/header_bytes.py`): 183,600 frames, 18.06 MB of frame payload (98 bytes a frame), topic 9.39 MB without
headers and 9.77 MB with, **+4.1 %, 2.1 bytes a frame** after Kafka's zstd batch compression [measured]. The header is
66 bytes raw [arithmetic]; it compresses because every frame of a chunk carries the same one. A header per frame
rather than per sampled frame is the simple choice; sampling would cut it further.

## 2. The four questions, in each backend

The same questions to each backend over the second pass (25 minutes, `four_questions.py`): sums of each series'
largest value for counters, the largest value for gauges.

| Question | VictoriaMetrics | OpenObserve | duckdb-otlp |
|---|---|---|---|
| Rows sent by the feeder | 49,570,543 | 49,570,543 | 49,570,543 |
| Rows received by `lakectl` | 49,570,543 | 49,570,543 | 49,570,543 |
| Rows written (committed) | 49,570,543 | 49,570,543 | 49,570,543 |
| Frames parked (unknown layout) | 3 | 3 | 3 |
| Feeder delivery errors | 0 | 0 | 0 |
| Catalog commit conflicts | 0 | 0 | 0 |
| Most messages behind | 329,400 | 329,400 | 329,400 |
| Longest time since a commit (s) | 98 | 98 | 98 |
| Median query time | 1.0 ms | 9.5 ms | 20.8 ms |
| Query language | MetricsQL/PromQL | PromQL (also SQL) | SQL over Quack |

[measured]. The three frames parked at a writer's start, before its first dictionary reload, and were decoded on the
next loop; nothing was dropped. The 329,400 is a drain worker reading a backlog, as intended.

The PromQL is one line per question, for example `sum(max_over_time(lake_ingest_rows_written_total[25m]))`. The SQL
reads duckdb-otlp's flat OTLP tables, for example:

```sql
SELECT sum(v) FROM (
  SELECT service_instance_id, metric_attributes, max(coalesce(double_value, int_value)) AS v
  FROM otel.main.otlp_metrics_sum WHERE name = 'lake.ingest.rows_written' AND time_unix_nano > now() - INTERVAL 25 MINUTE
  GROUP BY ALL)
```

Metric names differ by backend: VictoriaMetrics with Prometheus naming adds unit suffixes (`_total`, `_seconds`, and
`_ratio` for unit `1`, which is why every gauge here has an explicit unit), OpenObserve only replaces dots, and
duckdb-otlp keeps the OTel name. Dashboards and alerts are therefore per backend; the emitting code is not.

## 3. Kafka lag with `kafkametrics`

| Setting | What the receiver reported | `lakectl`'s own lag gauge |
|---|---|---|
| Default (offsets only in the catalog) | `kafka.partition.current_offset`, `oldest_offset`, replicas, broker count. **No consumer group** for `lakectl` or `live-edge` | Up to 49,980 messages behind during the paced runs |
| `LAKECTL_KAFKA_COMMIT=1` (`replay` run) | `kafka.consumer_group.lag` for group `lakectl`, partition 0: peak 43,690 | Peak 49,980 |

[measured]. The writer's offsets live in the catalog by design (ADR 0007: offsets and files in one commit, so a crash
never double-writes), so Kafka has nothing to report until the writer also commits there. The copy is
fire-and-forget after the catalog commit and is never read back; on restart `lakectl` still starts from the catalog.
The live edge keeps no offsets at all and would need its own gauge.

## 4. Per-worker metrics during a D1 drain

Four `lakectl` workers, one per partition of `tlm.rt`, metrics every 2 s, the same day backlog: 741,228 rows/s, 18.3 s
of CPU in total [measured]. What the backends show per worker, with no log scraping:

| Partition | Rows written | Batches | Most messages behind | Write s (sum) | Commit s (sum) | Worker CPU s |
|---|---|---|---|---|---|---|
| 0 | 691,200 | 1 | 172,800 | 0.11 | 0.03 | 3.5 |
| 1 | 3,067,200 | 2 | 129,600 | 0.68 | 0.10 | 4.3 |
| 2 | 3,110,400 | 2 | 172,800 | 0.50 | 0.06 | 4.5 |
| 3 | 4,147,200 | 3 | 259,200 | 0.54 | 0.10 | 6.0 |

[measured; CPU from cgroups]. The skew is the point: frames are keyed by packet, and one partition carries six times
the rows of another, so the busiest worker sets the drain time. This is the per-worker view D1 had to reconstruct from
logs. The D3 jobs (parallel close-day and dbt) were not re-run with OTel; their spans and metrics would come from the
same code.

Two problems found here and fixed in this branch: a worker killed with `docker rm -f` lost its last metric interval
(drain.py now stops workers with SIGTERM first, and `lakectl` flushes on SIGTERM), and workers on the same partition
in successive runs shared a `service.instance.id` (it now includes the host name).

## 5. One replay, traced

`testbed/d6/replay_trace.py` under one root span: the feeder publishes the first 30 minutes of the tiny tier (229,500
rows, 15,300 frames, 30 chunks); the running `lakectl` commits them in its next 60 s batch; then the dataset's own file
for that interval goes in as a replay through the adapter's `ingest_file`, which runs close-day over the window.

| Span (service) | Depth | ms |
|---|---|---|
| replay drill (harness) | 0 | 60,719 |
| publish tlm.rt × 30 (harness, as producer) | 1 | |
| process tlm.rt (`lakectl`) | 2 | 144 |
| ├ write live batch | 3 | 91 |
| └ catalog commit | 3 | 52 |
| replay file (harness) | 1 | 686 |
| close day | 2 | 685 |
| ├ stage replay and live rows | 3 | 143 |
| ├ write day files and commit | 3 | 365 |
| │ └ catalog commit | 4 | 15 |
| ├ remove live batches | 3 | 111 |
| └ verify static keys | 3 | 39 |

[measured]: 41 spans, 2 services, one trace; realtime visible 60.0 s after the feed (the batch timer), the replay took
0.7 s, and the window held 229,500 rows before and after, the dataset's count. The trace was queryable in VictoriaTraces
18 s after it ended. The wiki's demo idea also named tile-cache invalidation; our close-day does not invalidate the
tile cache (tiles are keyed by static key and the service reads footers per request), so there is no span for it.

## 6. Backends: resources, storage, setup

Over the 25-minute second pass, from each container's cgroup [measured]:

| | CPU s (share of one core) | Memory MB (peak) | Disk after the whole session (~70 min) | Image MB | Processes |
|---|---|---|---|---|---|
| Collector | 2.6 (0.18 %) | 64 | none | 526 | 1 |
| VictoriaMetrics | 4.9 (0.33 %) | 59 | 1 | 51 | 1 |
| VictoriaTraces | 3.6 (0.24 %) | 135 | 9 | 45 | 1 |
| VictoriaLogs | 0.7 (0.04 %) | 4 | 1 | 45 | 1 |
| Grafana | 5.2 (0.35 %) | 80 | 2 | 994 | 1 |
| duckdb-otlp | 26.4 (1.77 %) | 109 | 23 (8 MB Parquet, 3 MB catalog) | 515 | 1 |
| OpenObserve | 5.8 (0.39 %) | 505 | 20 | 705 | 1 |

Memory is the cgroup's usage, which includes page cache. No service emits OTel logs yet, so VictoriaLogs and the log
paths of the other two backends were idle; only metrics and traces were compared.

What each needed [measured unless tagged]:

| | Setup | Gotchas met here |
|---|---|---|
| VictoriaMetrics + Grafana | Four small Go binaries and Grafana; OTLP endpoints built in; a datasource file and a dashboard JSON | `-opentelemetry.usePrometheusNaming` adds unit suffixes; Grafana keeps reading a replaced single-file bind mount's old inode (mount the directory) |
| duckdb-otlp | One binary; `--mode local-ducklake`; a bearer token or `--no-auth` on any non-loopback bind; a Quack token for SQL | Needs DuckDB's extension site at start (worked around with the PyPI wheels); by default it `CHECKPOINT`s every 5 min and expires snapshots and files after 15 min: 115 snapshots were left of about 7.7 a minute, i.e. about 11,000 a day without expiry [measured; arithmetic] |
| OpenObserve | One binary; root user and password in the environment; OTLP at `/api/default` with basic auth | Panics at start if the password lacks upper case, a digit and a symbol; vendor telemetry on unless `ZO_TELEMETRY=false`; SSO and fine RBAC are Enterprise [doc] |

**Is an observability lake of our own worth keeping for years?** The session's whole OTel traffic (24,132 spans,
2,938 metric points from the services and 5,268 from `kafkametrics`) took 8 MB of Parquet in duckdb-otlp [measured].
At about 250 bytes an item, one writer at the mission rate (1,440 batch traces of four spans and about 30 series every
10 s, roughly 265,000 items a day) would take about 65 MB a day, 24 GB a year [arithmetic, rough]. That is cheap to
keep; the question is less the bytes than whether anyone queries year-old pipeline metrics, which this demo cannot
answer.

## Against the research

| Research claim | Source | D6 result | Verdict |
|---|---|---|---|
| Adopting OTLP at S12 makes the backend swappable without touching services; cost is an SDK and one Collector | landscape/opentelemetry | Three backends from one Collector, identical answers; swapping is an exporter edit. 5 % writer CPU in a drain, 0.18 % of a core for the Collector | **Confirms** |
| Overhead per batch commit expected negligible, unmeasured | landscape/opentelemetry, demo candidates | About 0.1 s of CPU per batch; no change to commit time, lag or correctness | **Confirms**, now measured |
| `kafkametrics` confirms lag per partition for `lakectl` and `live-edge` without code | landscape/opentelemetry | Neither consumer commits offsets to Kafka, so no group appears; one opt-in line makes `lakectl` visible; `live-edge` needs its own gauge | **Contradicts** for our design |
| Trace context in Kafka headers lets one pass or replay be followed producer → writer → catalog commit | landscape/opentelemetry | One 41-span trace including close-day; +4.1 % on Kafka disk | **Confirms**, with the cost |
| Kafka and messaging semantic conventions are Development status | landscape/opentelemetry | Used as written; names may change | Unchanged |
| No first-party Dagster OTel integration | landscape/opentelemetry (open question) | None in 1.13.32; a 60-line sensor does it | **Confirms and answers** the question |
| duckdb-otlp maintenance (CHECKPOINT every 5 min, orphan deletion) would break lake-contract rules if pointed at telemetry | landscape/smithclay-otel-duckdb | 14 checkpoints; snapshots older than 15 min expired | **Confirms**: separate catalog only |
| Whether duckdb-otlp maintenance can be fully disabled | landscape/smithclay-otel-duckdb (open question) | Not tested here; on its own lake it does no harm | Still open |
| Author's ~90 K rows/s on one process | landscape/smithclay-otel-duckdb | Not reproduced: our OTel volume is about 2 items a second | **Not tested** |
| OpenObserve: OTLP in, Parquet on disk, SQL out, one binary | landscape/openobserve | All true; highest memory of the three; strict password policy; telemetry on by default | **Confirms** |
| Our own volume is tiny, so OTAP's throughput does not matter for S12 | landscape/opentelemetry | About 8,200 metric points and 24,000 spans over the whole session | **Confirms** |

Not tested: OTel logs from any service; the Dagster sensor under the daemon; `live-edge`, tile service and
PostgreSQL/Versity receivers; GreptimeDB as the third backend (OpenObserve was chosen); duckdb-otlp writing to
PostgreSQL + S3 instead of its local catalog; anything over the lab link; month-long retention.

## Changes in this branch

- `lake/lakecore/otel.py`: OTel helpers, no-ops unless an endpoint is set.
- `lake/lakectl/__main__.py`: ingest metrics, lag gauges (topic end read in the consuming thread), batch and commit
  spans continuing the producer trace, close-day spans and metrics, `LAKECTL_KAFKA_COMMIT`, flush on SIGTERM.
- `lake/testbed_adapter.py`: a `replay file` span around `ingest_file`.
- `pipelines/orchestration/otel_runs.py` and `defs.py`: the Dagster run-status sensors.
- `images/python/requirements.txt`: opentelemetry-sdk and the OTLP/HTTP exporter 1.46.2.
- `testbed/d6/`: side-stack, Collector config, dashboard, scripts; `testbed/rounds/d6-*.toml`;
  `testbed/d1/drain.py` stops workers with SIGTERM before removing them.
- lakehouse-testbed (separate PR): `TESTBED_OTEL=1` gives the Kafka feeder counters, PRODUCER spans and `traceparent`
  headers; frames and values are unchanged.
