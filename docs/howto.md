# How to

## Query in a notebook

```python
import lakekit
con = lakekit.connect()                                   # read-only

lakekit.search(con, 'battery')                            # find channels
con.sql("FROM chan(['PWR_BUS_V', 'PWR_MODE'], now() - INTERVAL 1 HOUR, now())")   # by name, with enum labels
con.sql("FROM telem(4, current_date - 1, current_date)")  # by id, raw columns
con.sql("FROM rollup('BATT_TEMP', current_date - 7, current_date, '1h')")          # long spans
con.sql("FROM lake.detect.det_threshold ORDER BY t_start DESC")                    # catalog tables
```

Without SQL, use the same data as lazy Polars-style frames ([Narwhals](https://narwhals-dev.github.io/narwhals/)). DuckDB still runs the query:

```python
import narwhals as nw
lakekit.wide(con, ['BATT_TEMP', 'PWR_HTR_STATE'], '2026-12-08', '2026-12-09', every='1m')   # one column per channel
lakekit.frame(con, ['PWR_BUS_V'], t0, t1).filter(nw.col('alarm') > 0).collect('polars')     # chan() rows
lakekit.attach(con, 'ops'); lakekit.table(con, 'ops.public.commands')                       # another mission database
```

- `chan` and `telem` read the files directly and refuse spans longer than 31 days. For longer spans use `rollup` or a dbt model.
- Call `lakekit.refresh(con)` after midnight UTC to pick up the newly closed day.
- From your own machine, outside Docker, run:
  ```bash
  pip install -r images/python/requirements.txt
  PYTHONPATH=lake python
  ```
  The connection defaults already point at the localhost ports.

## Watch displays

Open http://localhost:8080/openmct/ and expand **Spacecraft → Displays**. Use the time conductor to switch between realtime and fixed spans. Any channel can be dragged into a new plot. Your edits stay in the browser's local storage.

## Add a derived channel

Write one decorated Python function. Open `derive-a-channel.py` in marimo for the guided version.

```python
import lakekit.derive as ld, narwhals as nw

@ld.channel("PWR_NET_P", units="W", inputs=["PWR_BUS_V", "PWR_SA_I", "PWR_BUS_I"])
def net_power(f):
    """Net power into the battery."""
    return f.with_columns(value=nw.col("PWR_BUS_V") * (nw.col("PWR_SA_I") - nw.col("PWR_BUS_I")))

ld.run_local(net_power, PWR_BUS_V=[28.0], PWR_SA_I=[7.0], PWR_BUS_I=[3.0])   # Polars, no lake
ld.preview(con, net_power, '2026-12-08', '2026-12-09')                        # DuckDB, any span
ld.promote(net_power, tests=[test_a, test_b])   # writes channels/, channels/tests/, pipelines/models/derived/
ld.test(net_power); ld.build_dev(net_power)     # pytest, then dbt into your personal lake (me.derived.net_power)
```

Commit the three files and open a merge request; CI runs `pytest channels`. Once it is merged, Dagster builds the model over all history and then incrementally, recomputing only the days whose inputs arrived since the last run. In this demo, run `docker compose restart dagster` so that Dagster sees a new model. A stateful channel (`shift`, rolling) needs `lookback=`. Keep `round()` out of channel logic.

SQL models work too: copy `pipelines/models/derived/bus_power.sql`, keep `tags=['derived_channel']` and the `core_days(...)` filter, and build with `docker compose exec dagster sh -c 'cd /opt/lake/pipelines && dbt build -s my_model --profiles-dir .'`. Detections follow the same pattern in `models/detect/`.

## Keep your own tables

```python
con = lakekit.connect(write=True)          # attaches your personal lake as `me`
con.sql("CREATE TABLE me.main.t AS FROM chan(['BATT_V'], now() - INTERVAL 1 DAY, now())")
con.sql("FROM me.main.t JOIN lake.ref.passes p ON scet BETWEEN p.aos AND p.los")
```

The shared lake stays read-only. To add a user, give them a role and a `lake_<user>` database in `postgres/init.sql`.

## Connect an AI assistant

No model or key is bundled. To point marimo's AI panel at any OpenAI-compatible endpoint, set these in your shell or in a `.env` file next to `docker-compose.yml` (see `.env.example`), then run `docker compose up -d marimo`:

```bash
LAKE_AI_BASE_URL=http://host.docker.internal:11434/v1   # Ollama, vLLM, LiteLLM, a hosted API ...
LAKE_AI_MODEL=qwen3-coder                               # whatever that endpoint serves
LAKE_AI_API_KEY=...                                     # optional; read from the environment, never written to disk
LAKE_AI_MODE=agent                                      # ask (read only) | agent (suggests edits) | code_mode (full access)
```

At start, the marimo container writes its config with [lake/lakekit/RULES.md](../lake/lakekit/RULES.md) as custom rules. Every prompt then carries lakekit's dos and don'ts. Without `LAKE_AI_BASE_URL`, pick a model in marimo's Settings > AI instead.

Other agents:

| Agent | Connect to | Gets |
|---|---|---|
| Any MCP client | `http://localhost:8000/mcp` | Read-only lake tools; the rules as prompt and resource `lakekit_rules` |
| Any MCP client | `http://localhost:2718/mcp/server` | The live marimo notebooks: cells, variables, errors, lint (experimental) |
| Claude Code, Codex, OpenCode | marimo's chat panel > "pair your own coding agent" | Runs code in the live kernel ([marimo pair](https://docs.marimo.io/)) |
| Coding agents in this repo | [AGENTS.md](../AGENTS.md) | Where the rules and checks are |

```bash
claude mcp add --transport http lake http://localhost:8000/mcp     # Claude Code; other clients take the same URL
```

The lake tools accept read-only SQL only and cannot touch the filesystem ([reference](reference.md#mcp-tools)).

## Load more history

```bash
./lake.sh reset && HISTORY_DAYS=30 ./lake.sh up     # ~7 s and ~18 MB per day
```
