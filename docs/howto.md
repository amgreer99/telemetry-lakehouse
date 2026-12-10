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

1. Copy `pipelines/models/derived/bus_power.sql`.
2. Set `meta.channel`, `units` and `inputs`, and keep `tags=['derived_channel']`.
3. Keep the `core_days(...)` filter, which recomputes only the days with new arrivals.
4. Wait for the 10-minute schedule, or materialize the model in Dagster. To build it by hand:
   ```bash
   docker compose exec dagster sh -c 'cd /opt/lake/pipelines && dbt build -s my_model --profiles-dir .'
   ```
5. The channel appears in `lake.ref.derived_channels` and as `lake.derived.my_model`.

Detections follow the same pattern in `models/detect/`.

## Keep your own tables

```python
con = lakekit.connect(write=True)          # attaches your personal lake as `me`
con.sql("CREATE TABLE me.main.t AS FROM chan(['BATT_V'], now() - INTERVAL 1 DAY, now())")
con.sql("FROM me.main.t JOIN lake.ref.passes p ON scet BETWEEN p.aos AND p.los")
```

The shared lake stays read-only. To add a user, give them a role and a `lake_<user>` database in `postgres/init.sql`.

## Ask an AI assistant

```bash
claude mcp add --transport http lake http://localhost:8000/mcp
```

Tools are listed in [reference](reference.md#mcp-tools). They accept read-only SQL only and cannot touch the filesystem.

## Load more history

```bash
./lake.sh reset && HISTORY_DAYS=30 ./lake.sh up     # ~7 s and ~18 MB per day
```
