# Operations

## Commands

| Command | Does |
|---|---|
| `./lake.sh up` | Builds images, starts the stack, loads missing history, prints URLs. `LAKE_NO_BUILD=1` skips the build |
| `./lake.sh status` | Day states, row counts, live lag |
| `./lake.sh test` | 13 end-to-end checks. `SKIP_NOTEBOOKS=1` skips the notebook runs |
| `./lake.sh logs [service]` | Follows logs |
| `./lake.sh down` | Stops the stack. Data stays in Docker volumes; days missed while down are backfilled on the next `up` |
| `./lake.sh reset` | Stops the stack and deletes everything |

Writer commands run with `docker compose exec lakectl python -m lakectl <cmd>`:

| Command | Does |
|---|---|
| `status` | Shows `ops.day_state` |
| `close-due` | Closes every live day before today. Dagster runs it hourly at :05 |
| `close-day D [--force]` | Closes one day. `--force` rewrites a verified day in place |

## Schedules

| Job | When | Defined in |
|---|---|---|
| `dbt_build` | Every 10 min | `pipelines/orchestration/defs.py` |
| `close_due` | Hourly at :05 | same |

Dagster runs one job at a time. Run logs are in the UI at :3000.

## Reprocess a day

```bash
docker compose stop tile-service live-edge
docker compose exec lakectl python -m lakectl close-day 2026-12-08 --force
docker compose start tile-service live-edge
docker compose exec apache sh -c 'rm -rf /var/cache/apache2/tiles/*'
```

dbt picks up the new `loaded_at` on its next run and recomputes the affected days.

If a reprocess dies after it starts writing, the catalog still holds the old file sizes and the day becomes unreadable. Overwriting in place has this cost ([D5](decisions.md#d5)). In this demo, recover with `./lake.sh reset`.

## Ports

| Port | Service |
|---|---|
| 8080 | Apache: Open MCT, `/api`, `/live`, `/lake` (S3) |
| 8888, 2718 | JupyterLab, marimo |
| 3000 | Dagster |
| 8000 | MCP |
| 2718 `/mcp/server` | marimo's MCP endpoint (experimental) |
| 5433 | PostgreSQL |
| 7070 | S3, direct (writers) |
| 29092 | Kafka |

All ports bind to localhost only.

## Troubleshooting

| Symptom | Check |
|---|---|
| `up` stops at "init failed" | `./lake.sh logs init` |
| Plots are empty | `curl localhost:8080/api/v1/stats`, then `./lake.sh logs tile-service` |
| Realtime is stale | `curl localhost:8080/live/v1/status` and check `lag_s`; `./lake.sh logs c2-sim` |
| New channel or day not visible in a notebook | `lakekit.refresh(con)` |
| "span longer than 31 days" | Use `rollup()` or a dbt model |
| "No magic bytes found" | An interrupted reprocess; see above |
| Frames parked | A layout is missing from `tlm.dict`; the producer must publish layouts first |
