# Architecture

## Components

| Container | Role | Code |
|---|---|---|
| `c2-sim` | Simulates the ground system's unpacker: publishes packet layouts to `tlm.dict`, then one typed frame per packet sample to `tlm.rt` | `lake/c2sim`, `lake/lakecore/frames.py` |
| `kafka` | Realtime transport. `tlm.rt` keeps 3 days; `tlm.dict` is compacted | image |
| `lakectl` | The only telemetry writer. Ingests minute batches and closes days | `lake/lakectl` |
| `versity` | S3 gateway on a POSIX volume | image |
| `postgres` | DuckLake catalog, plus per-user catalogs | `postgres/init.sql` |
| `live-edge` | Keeps a 2 h in-memory ring per channel, streams over SSE, evaluates a live rule | `lake/live_edge` |
| `tile-service` | Serves Arrow M4 tiles for displays | `lake/tile_service` |
| `apache` | Front door: Open MCT, the tile cache, and proxies for SSE and S3 | `images/apache` |
| `dagster` | Schedules dbt every 10 min (SQL models and the Python derived channels in `channels/`) and day close hourly | `pipelines/orchestration`, `channels` |
| `jupyter`, `marimo` | Notebooks using `lakekit` | `notebooks`, `lake/lakekit` |
| `lake-mcp` | Read-only tools for AI assistants | `lake/lake_mcp` |
| `init` | One-shot setup: bucket, topics, catalog, dictionary, history, first dbt build | `lake/lakectl` |

One Python image, `images/python`, serves every Python container.

## Data flow

```mermaid
sequenceDiagram
  participant C as c2-sim
  participant K as Kafka
  participant W as lakectl
  participant S as S3
  participant P as catalog
  participant L as live-edge
  participant D as Open MCT
  C->>K: layouts (tlm.dict), then frames (tlm.rt)
  K->>L: frames
  L-->>D: SSE points, 250 ms
  K->>W: frames
  W->>S: live batch (each minute)
  W->>P: register batch + offsets, one commit
  Note over W: after midnight UTC
  W->>S: day × packet files + rollups
  W->>P: swap live batches for day files, one commit
  W->>S: delete live batches, then verify
```

A display reads history as tiles from `tile-service` through Apache's cache, and realtime from `live-edge`. It fills the gap between them from `/live/v1/recent`.

## Storage

One narrow table holds all telemetry: `channel_id, scet, ert, dn, eu, status, alarm, src, dict_version, loaded_at`. Data is Parquet with zstd compression, sorted by `(channel_id, scet)`.

| Key under `s3://lake/` | Contents |
|---|---|
| `flight/telemetry/flight/day=D/packet=PPP/data.parquet` | Closed days: one file per packet |
| `flight/live/flight/day=D/<offsets>.parquet` | The open day: minute batches |
| `flight/rollups/flight/level=60s\|1h/day=D/data.parquet` | M4 rollups |
| `flight/ref/channels.parquet` | Dictionary |
| `flight/derived/…`, `flight/detect/…` | dbt outputs, with names chosen by DuckLake |
| `users/<user>/…` | Personal lakes |

Closed-day keys are computable from the dictionary and a time range. Telemetry readers (`telem()`, `chan()`, tiles) compute those keys and skip the catalog ([D1](decisions.md#d1)). The catalog registers the same files, so SQL over `lake.tlm.telemetry` sees identical rows.

## Day lifecycle

```mermaid
stateDiagram-v2
  [*] --> live: first batch
  live --> promoted: close (dedup, write, one commit)
  promoted --> verified: static keys match catalog
  verified --> promoted: reprocess (--force)
```

During close, replay (`src=2`) beats realtime (`src=0`). Display caches hold closed tiles for one day and live tiles for 2 s.

## Catalog

| Schema | Tables | Writer |
|---|---|---|
| `tlm` | `telemetry`, `rollup_60s`, `rollup_1h` | lakectl |
| `ref` | `channels`, `passes`, `runs`, `annotations`, `derived_channels` | lakectl, dbt |
| `ops` | `day_state`, `kafka_offsets` | lakectl |
| `derived`, `detect`, `reports` | dbt models | dbt |

Roles: `lake_writer` owns the catalog, `lake_reader` can only SELECT, and each analyst owns a personal catalog database.
