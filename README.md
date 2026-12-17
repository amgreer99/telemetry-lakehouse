# Telemetry lakehouse

A complete spacecraft-telemetry lakehouse on one machine. One command starts it. A week of synthetic history is preloaded, and a simulated downlink keeps streaming.

```bash
./lake.sh up      # build, start, load history (3–6 min first time)
./lake.sh test    # 12 end-to-end checks
./lake.sh down    # stop; ./lake.sh reset also deletes data
```

Needs Docker Compose v2, 4 GB of RAM for Docker, and 3 GB of disk.

| Open | For |
|---|---|
| http://localhost:8080/openmct/ | Displays: live and historical plots, limits |
| http://localhost:8888/ | JupyterLab: start with `01-quickstart.ipynb` |
| http://localhost:2718/ | marimo explorer |
| http://localhost:3000/ | Dagster: pipelines, schedules, runs |
| http://localhost:8000/mcp | MCP server for AI assistants |

```python
import lakekit
con = lakekit.connect()
con.sql("FROM chan(['PWR_BUS_V', 'BATT_SOC'], now() - INTERVAL 2 HOUR, now())")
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
| [howto](docs/howto.md) | Querying, displays, derived channels, personal tables, MCP |
| [operations](docs/operations.md) | Commands, rules, reprocessing, troubleshooting |
| [data](docs/data.md) | The simulated spacecraft and the events to find |
| [reference](docs/reference.md) | Tables, macros, HTTP endpoints, MCP tools |
| [testbed](docs/testbed.md) | The stack as the lakehouse-testbed baseline (demo D0): adapter, how to run it, results |
| [testbed-d2](docs/testbed-d2.md) | Demo D2: the ten testbed queries through in-process DuckDB, Flight SQL fronts, Quack, GizmoSQL, GreptimeDB and Arc; swap test, access probes, link costs |

## Scope

| | |
|---|---|
| **Real** | Typed Kafka frames, offsets committed with data, static-key reads, the DuckLake catalog, day close and verification, incremental dbt, the tile cache, the live stream, a read-only role, personal lakes, MCP |
| **Simplified** | The simulator also plays replay. Today's first hours arrive as a burst. Rollups are daily. Dagster uses SQLite storage. There is one dataset and one dictionary version |
| **Absent** | SSO and OAuth: every UI is open and services share the root S3 key. Also observability, high availability, and dictionary-change rollout |
| **Untested** | macOS. All timings come from one Linux VM |

All data is synthetic. The passwords are throwaway demo values.
