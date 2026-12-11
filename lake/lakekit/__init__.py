"""lakekit: the analyst's connection to the lake (docs/howto.md).

    import lakekit
    con = lakekit.connect()                       # DuckDB session: telem(), chan(), rollup(), the dictionary, the lake catalog
    con.sql("FROM chan(['PWR_BUS_V', 'PWR_BUS_I'], now() - INTERVAL 2 HOUR, now())")
    con = lakekit.connect(write=True)             # + your personal DuckLake as `me` (shared lake stays read-only)

Without SQL (Narwhals, Polars syntax; DuckDB still runs the query, so it spills instead of filling RAM):

    import narwhals as nw
    lakekit.frame(con, ['BATT_TEMP'], '2026-12-04', '2026-12-05').filter(nw.col('value') > 19).collect('polars')
    lakekit.wide(con, ['BATT_TEMP', 'PWR_HTR_STATE'], t0, t1, every='1m')   # one column per channel, resampled
    lakekit.table(con, 'lake.ref.passes')                                     # any catalog or attached table
    lakekit.attach(con, 'ops')                                                # another mission database, read-only

Telemetry reads skip the catalog (D1): telem() and chan() compute the static keys of closed days from the
dictionary, and list the open day's live batches (one LIST). The catalog (`lake`) is for everything else:
derived tables, detections, passes, runs, annotations and SQL over the whole telemetry table.

Demo differences from production: no `lake login` (no SSO here),
the catalog is read live from PostgreSQL as a read-only role instead of a cached DuckDB-file copy, and the S3 key is
the store's root key.
"""
import datetime as dt
import os
import time

from lakecore import config, duck, keys

LONG_SPAN_DAYS = 31


def _q(c, sql, params=None):
    return c.execute(sql, params).fetchall() if params else c.execute(sql).fetchall()


def connect(write=False, user=None, catalog=True, threads=None):
    c = duck.connect(endpoint=config.S3_READ_ENDPOINT, threads=threads)
    # Big work spills to disk instead of exhausting the notebook's memory (round 6: a week pulled into Polars took 7 GB).
    c.execute(f"SET memory_limit = '{config.MEMORY_LIMIT}'")
    c.execute(f"SET temp_directory = '{config.TEMP_DIR}'")
    if catalog:
        duck.attach_reader(c)
    for attempt in range(30):          # the front door may still be starting
        try:
            c.execute(f"CREATE OR REPLACE TABLE channels AS SELECT * FROM read_parquet('{keys.DICT_KEY}')")
            break
        except Exception:
            if attempt == 29:
                raise
            time.sleep(2)
    refresh(c)
    if write:
        user = user or os.environ.get("LAKE_USER", "analyst1")
        c.execute(f"ATTACH IF NOT EXISTS 'ducklake:postgres:{config.personal_dsn(user)}' AS me "
                  f"(DATA_PATH 's3://{config.BUCKET}/users/{user}/')")
    return c


def refresh(c):
    """Re-list which days are closed (static keys) and which are open (live batches), and rebuild the macros.
    Call it after midnight UTC, or when a day you are reading has just been closed."""
    closed = [r[0] for r in _q(c, f"SELECT DISTINCT regexp_extract(file, 'day=([0-9-]+)', 1)::DATE FROM "
                                  f"glob('{keys.ROOT}/telemetry/{config.DATASET}/day=*/packet=001/data.parquet') ORDER BY 1")]
    live = [r[0] for r in _q(c, f"SELECT DISTINCT regexp_extract(file, 'day=([0-9-]+)', 1)::DATE FROM "
                                f"glob('{keys.ROOT}/live/{config.DATASET}/day=*/*.parquet') ORDER BY 1")]
    live = [d for d in live if d not in closed]
    # Day lists are literals in the macro bodies, not session variables, so every cursor of the connection sees them
    # (JupySQL, SQLAlchemy pools and marimo open cursors; round 6 found chan() failing there).
    days = lambda ds: "[" + ", ".join(f"DATE '{d}'" for d in ds) + "]::DATE[]"
    closed_l, live_l = days(closed), days(live)
    c.execute("SET VARIABLE closed_days = ?::DATE[]", [closed])   # still read by the tile service on its own connection
    c.execute("SET VARIABLE live_days = ?::DATE[]", [live])
    ids = _q(c, "SELECT name, channel_id, packet FROM channels")
    name_to_id = "MAP {" + ", ".join(f"'{n}': {i}" for n, i, _ in ids) + "}"
    id_to_pkt = "MAP {" + ", ".join(f"{i}: {p}" for _, i, p in ids) + "}"
    root = f"{keys.ROOT}"
    ds = config.DATASET
    files = (lambda pk: f"""CASE WHEN t1::TIMESTAMP - t0::TIMESTAMP > INTERVAL {LONG_SPAN_DAYS} DAY
        THEN [error('span longer than {LONG_SPAN_DAYS} days: use rollup(), a derived table, or run it month by month')]
        ELSE flatten([CASE
          WHEN list_contains({closed_l}, d::DATE)
            THEN [printf('{root}/telemetry/{ds}/day=%s/packet=%03d/data.parquet', strftime(d, '%Y-%m-%d'), p) FOR p IN {pk}]
          WHEN list_contains({live_l}, d::DATE)
            THEN [printf('{root}/live/{ds}/day=%s/*.parquet', strftime(d, '%Y-%m-%d'))]
          ELSE []::VARCHAR[] END
        FOR d IN generate_series(date_trunc('day', t0::TIMESTAMP), date_trunc('day', t1::TIMESTAMP - INTERVAL 1 MICROSECOND), INTERVAL 1 DAY)]) END""")
    # telem(channel_id, t0, t1): one channel, [t0, t1). The channel filter is a constant, so row groups are pruned.
    c.execute(f"""CREATE OR REPLACE MACRO telem(ch, t0, t1) AS TABLE
      SELECT channel_id, scet, ert, dn, eu, status, alarm, src, dict_version, loaded_at
      FROM read_parquet({files(f'[map_extract_value({id_to_pkt}, ch)]')})
      WHERE channel_id = ch AND scet >= t0::TIMESTAMP AND scet < t1::TIMESTAMP""")
    # chan(['NAME', ...], t0, t1): by name, several channels, with the enum label
    c.execute(f"""CREATE OR REPLACE MACRO chan(names, t0, t1) AS TABLE
      SELECT k.name, t.scet, coalesce(t.eu, t.dn::DOUBLE) AS value,
             CASE WHEN k.type = 'STATUS' THEN k.labels[t.dn + 1] END AS label, k.units, t.alarm, t.dn, t.eu, t.src, t.channel_id
      FROM read_parquet({files(f'list_distinct([map_extract_value({id_to_pkt}, map_extract_value({name_to_id}, n)) FOR n IN names])')}) t
      JOIN channels k ON k.channel_id = t.channel_id
      WHERE t.channel_id BETWEEN list_min([map_extract_value({name_to_id}, n) FOR n IN names])
                            AND list_max([map_extract_value({name_to_id}, n) FOR n IN names])
        AND list_contains(names, k.name)
        AND t.scet >= t0::TIMESTAMP AND t.scet < t1::TIMESTAMP""")
    # rollup('NAME', t0, t1, '60s' | '1h'): M4 buckets for long spans (closed days only; built when a day closes)
    c.execute(f"""CREATE OR REPLACE MACRO rollup(name, t0, t1, level) AS TABLE
      SELECT k.name, r.* EXCLUDE (loaded_at)
      FROM read_parquet([printf('{root}/rollups/{ds}/level=%s/day=%s/data.parquet', level, strftime(d, '%Y-%m-%d'))
                         FOR d IN generate_series(date_trunc('day', t0::TIMESTAMP), date_trunc('day', t1::TIMESTAMP - INTERVAL 1 MICROSECOND), INTERVAL 1 DAY)
                         IF list_contains({closed_l}, d::DATE)]) r
      JOIN channels k ON k.channel_id = r.channel_id
      WHERE r.channel_id = map_extract_value({name_to_id}, name) AND r.bucket >= t0::TIMESTAMP AND r.bucket < t1::TIMESTAMP""")
    return c


def channel(c, name):
    """Dictionary row for one channel, as a dict."""
    r = c.execute("SELECT * FROM channels WHERE name = ?", [name])
    cols = [d[0] for d in r.description]
    rows = r.fetchall()
    return dict(zip(cols, rows[0])) if rows else None


def search(c, text):
    """Channels whose name, subsystem or description matches `text` (case-insensitive)."""
    return c.sql(f"""SELECT channel_id, name, subsystem, type, units, description FROM channels
                     WHERE name ILIKE '%' || $1 || '%' OR description ILIKE '%' || $1 || '%' OR subsystem ILIKE $1
                     ORDER BY channel_id""", params=[text])


# ---- Polars-style access for people who do not write SQL (Narwhals over DuckDB relations) ------------------------
def frame(c, names, t0, t1):
    """chan() as a lazy Narwhals frame: name, scet, value, label, units, alarm, ... Nothing is read until collect()."""
    import narwhals as nw
    return nw.from_native(c.sql("FROM chan($names, $t0::TIMESTAMP, $t1::TIMESTAMP)",
                                params={"names": list(names), "t0": str(t0), "t1": str(t1)}))


def wide(c, names, t0, t1, every="1m"):
    """Channels resampled to `every` ('10s', '1m', '15m', '1h'), one mean column per channel, column `t`. Built in SQL
    because Narwhals on DuckDB truncates only to whole units ('1m', not '10s')."""
    import narwhals as nw
    n, unit = int(every[:-1]), {"s": "SECOND", "m": "MINUTE", "h": "HOUR", "d": "DAY"}[every[-1]]
    cols = ", ".join(f"avg(value) FILTER (WHERE name = '{x}') AS \"{x}\"" for x in names)
    return nw.from_native(c.sql(f"SELECT time_bucket(INTERVAL {n} {unit}, scet) AS t, {cols} "
                                f"FROM chan($names, $t0::TIMESTAMP, $t1::TIMESTAMP) GROUP BY ALL ORDER BY t",
                                params={"names": list(names), "t0": str(t0), "t1": str(t1)}))


def table(c, name):
    """A catalog or attached table as a lazy Narwhals frame, e.g. 'lake.ref.passes', 'lake.derived.alarms', 'ops.public.commands'."""
    import narwhals as nw
    return nw.from_native(c.table(name))


def attach(c, name):
    """Attach a mission database listed in config.MISSION_DBS, read-only, as `name` (demo: 'ops', the command log)."""
    c.execute(f"ATTACH IF NOT EXISTS '{config.MISSION_DBS[name]}' AS {name} (TYPE postgres, READ_ONLY)")
    return c
