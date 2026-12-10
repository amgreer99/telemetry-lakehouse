# Decisions

Code comments cite these as `D1`–`D16`. All are settled except D16.

| # | Choice | Why | Rejected | Revisit if |
|---|---|---|---|---|
| <a id="d1"></a>D1 | **Static keys.** Telemetry readers compute file paths; the catalog is optional for them | Fewer round trips. Readers work without the catalog and survive DuckDB upgrades | Catalog-planned reads | A managed table service renames files |
| <a id="d2"></a>D2 | **Layout.** One narrow typed table, one zstd Parquet file per day × packet, 60 s and 1 h rollups | Range reads over a slow link favour small files and zstd | Wide tables; 128 MB+ files; Snappy; deep pyramids | Real telemetry compresses differently |
| <a id="d3"></a>D3 | **DuckLake** as the table format | Simple, SQL-native, plain Parquet. Exit means re-registering files | Iceberg, Delta, Hudi, Lance | Lake moves to AWS S3 Tables; Spark or Trino must read the tables; analysts must query across a WAN |
| <a id="d4"></a>D4 | **PostgreSQL catalog** for writers, with an index on file stats | Concurrent writers; mature backups | DuckDB-file or SQLite catalog for writers | Move to Iceberg |
| <a id="d5"></a>D5 | **Immutable days, one writer.** A reprocess overwrites whole files in place; day state is explicit | No versioned keys or manifests to manage | Versioned keys; row-level updates | Corrections become routine |
| <a id="d6"></a>D6 | **No data inlining, no catalog cleanup or merge** on telemetry | Inlining is slow at telemetry rates and invisible to key readers. Merges move data off its keys; cleanup can delete overwritten files | DuckLake defaults | Never, for telemetry |
| <a id="d7"></a>D7 | **Kafka for realtime; replay is truth.** Replay overwrites realtime at day close | Losing Kafka costs the live view, never data | Kafka as archive; files only | Kafka has no headroom |
| <a id="d8"></a>D8 | **Typed frames.** 19-byte header with a layout id, numeric payload, compacted dictionary topic | Compact. Unknown layouts are parked, never misdecoded | JSON, text, Avro, raw packets | Many producer languages (then Protobuf plus a registry) |
| <a id="d9"></a>D9 | **Live edge.** In-memory 2 h ring, refilled from Kafka, served over SSE. Live rules are provisional | Sub-second displays without a hot store | Redis or another hot database | Ops accept about 1 min freshness |
| <a id="d10"></a>D10 | **Tiles.** Fixed-grid Arrow M4 tiles behind Apache's cache, with a footer cache | Identical URLs collapse to one cache entry; M4 keeps the plot shape | Display SQL; per-request downsampling | Cache misses exceed 300 ms on the real store |
| <a id="d11"></a>D11 | **dbt-core** with an arrival watermark on `loaded_at`. Detections are models | Late data recomputes only the days it touches. Plain SQL in git | SQLMesh (no DuckDB 2 support); custom runners | dbt cannot keep up at scale |
| <a id="d12"></a>D12 | **Dagster OSS** over dbt | Asset graph, checks, schedules; a systemd timer is a full fallback | Airflow, cron | Per-user run audit is required |
| <a id="d13"></a>D13 | **No query server.** Clients run DuckDB with read-only access | Nothing to secure centrally; heavy work goes into dbt | A shared SQL endpoint | Row or channel security must be server-enforced |
| <a id="d14"></a>D14 | **Access.** SSO at Apache, prefix-scoped read-only keys, a SELECT-only catalog role, personal DuckLakes | Catalog write rights cannot be scoped per schema | Personal schemas in the shared catalog | Reviewers need row or column rules |
| <a id="d15"></a>D15 | **MCP server** with a fixed read-only tool set; runs and annotations as tables | AI assistants get answers without filesystem access | A generic DuckDB MCP server (can read local files) | Users need an investigation UI |
| <a id="d16"></a>D16 | **Open:** where the object store lives. Lean: Versity on-prem, real S3 later | Keys are identical on either | — | "S3" proves to mean AWS with S3 Tables (then see D3) |

## Rules these imply

1. Only `lakectl` writes telemetry, and only at static keys.
2. Corrections overwrite whole files, never with partial `DELETE` or `UPDATE`.
3. `DATA_INLINING_ROW_LIMIT 0` is set explicitly.
4. Never run `merge_adjacent_files`, `cleanup_old_files`, or a bare `CHECKPOINT` on telemetry.
5. Publish a layout before the first frame that uses it. Never tombstone `tlm.dict`.
6. Schema changes are additive nullable columns only.
7. Nobody gets write rights on the shared catalog. Personal work goes in a personal lake.
8. Overwrite a day only with long-lived readers stopped, then restart `tile-service` and `live-edge`.
9. Keep table-format calls in `lakecore/catalog.py` and `lakecore/duck.py`, so a move to Iceberg touches only those.
