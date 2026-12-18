# Telemetry lakehouse

A complete spacecraft-telemetry lakehouse on one machine. One command starts it. A week of synthetic history is preloaded, and a simulated downlink keeps streaming.

```bash
./lake.sh up      # build, start, load history (3–6 min first time)
./lake.sh test    # 13 end-to-end checks
./lake.sh down    # stop; ./lake.sh reset also deletes data
```

Needs Docker Compose v2, 4 GB of RAM for Docker, and 3 GB of disk.

| Open | For |
|---|---|
| http://localhost:8080/openmct/ | Displays: live and historical plots, limits |
| http://localhost:8888/ | JupyterLab: start with `01-quickstart.ipynb` |
| http://localhost:2718/ | marimo: `derive-a-channel.py` (exercises: analysis to a merged derived channel), `battery-warming.py`, `explore.py` |
| http://localhost:3000/ | Dagster: pipelines, schedules, runs |
| http://localhost:8000/mcp | MCP server for AI assistants ([connect your own model](docs/howto.md#connect-an-ai-assistant)) |

```python
import lakekit
con = lakekit.connect()
con.sql("FROM chan(['PWR_BUS_V', 'BATT_SOC'], now() - INTERVAL 2 HOUR, now())")
lakekit.wide(con, ['PWR_BUS_V', 'BATT_SOC'], '2026-12-08', '2026-12-09', every='1m')   # the same without SQL (Narwhals)
```

```mermaid
flowchart LR
  classDef open fill:#fff3cd,stroke:#b8860b,stroke-dasharray:5 3,color:#000
  SIM[C2 simulator] -->|typed frames| K[(Kafka)]
  K --> W[lakectl writer] --> S3[(S3 Parquet)]:::open
  W --> PG[(PostgreSQL catalog)]
  K --> LE[live edge]
  D[dbt + Dagster] --> PG & S3
  T[tile service] --> S3
  AP[Apache] --> OM[Open MCT]
  LE & T --> AP
  NB[notebooks, MCP] --> AP & PG
```

The object store is dashed amber because its location is an open decision ([D16](docs/decisions.md#d16)).

## Docs

| Page | Covers |
|---|---|
| [architecture](docs/architecture.md) | Components, data flow, storage layout, day lifecycle |
| [decisions](docs/decisions.md) | Each choice, its alternatives, and what would change it |
| [howto](docs/howto.md) | Querying with or without SQL, displays, derived channels in Python, personal tables, AI assistants |
| [operations](docs/operations.md) | Commands, rules, reprocessing, troubleshooting |
| [data](docs/data.md) | The simulated spacecraft and the events to find |
| [reference](docs/reference.md) | Tables, macros, HTTP endpoints, MCP tools |
| [testbed](docs/testbed.md) | The stack as the lakehouse-testbed baseline (demo D0): adapter, how to run it, results |
| [testbed-d2](docs/testbed-d2.md) | Demo D2: the ten testbed queries through in-process DuckDB, Flight SQL fronts, Quack, GizmoSQL, GreptimeDB and Arc; swap test, access probes, link costs |
| [d1-ingest](docs/d1-ingest.md) | Demo D1: `lakectl` vs Arc vs the Iceberg Kafka Connect sink, parallel writers, fault profiles |
| [d3-parallel-workers](docs/d3-parallel-workers.md) | Many DuckDB worker processes on one lake (demo D3): backfills, dbt slices, split scans, concurrent analysts |
| [d4-front-doors](docs/d4-front-doors.md) | Front-door connectors (demo D4): synthetic, Yamcs and F Prime GDS through one contract (ADR 0021) |
| [d5-deployment](docs/d5-deployment.md) | Demo D5: our stack (systemd + Ansible, and Compose) vs Arc, GreptimeDB, QuestDB and Kafka alone, from a clean host to a passing check; footprint and one upgrade. The playbook is [deploy/ansible/](deploy/ansible/) |
| [d6-observability](docs/d6-observability.md) | Demo D6: OpenTelemetry in the feeder, `lakectl` and Dagster; one Collector to VictoriaMetrics + Grafana, duckdb-otlp and OpenObserve; overhead, Kafka lag, one replay traced. The side-stack is [testbed/d6/](testbed/d6/) |
| [d8-database-or-files](docs/d8-database-or-files.md) | Demo D8: the dense day in QuestDB (native and Parquet partitions) and IoTDB (TsFile) vs our Parquet layout: bytes, load time, Q01/Q03, memory |

## Scope

| | |
|---|---|
| **Real** | Typed Kafka frames, offsets committed with data, static-key reads, the DuckLake catalog, day close and verification, incremental dbt, Python derived channels, the tile cache, the live stream, a read-only role, personal lakes, a second mission database, MCP |
| **Simplified** | The command log is a generated view. The simulator also plays replay. Today's first hours arrive as a burst. Rollups are daily. Dagster uses SQLite storage. There is one dataset and one dictionary version |
| **Absent** | SSO and OAuth: every UI is open and services share the root S3 key. Also observability, high availability, and dictionary-change rollout |
| **Untested** | macOS. All timings come from one Linux VM |

All data is synthetic. The passwords are throwaway demo values.
