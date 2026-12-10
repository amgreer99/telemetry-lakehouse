"""lakekit: the analyst's connection to the lake (docs/howto.md).

    import lakekit
    con = lakekit.connect()                       # DuckDB session: telem(), chan(), rollup(), the dictionary, the lake catalog
    con.sql("FROM chan(['PWR_BUS_V', 'PWR_BUS_I'], now() - INTERVAL 2 HOUR, now())")
    con = lakekit.connect(write=True)             # + your personal DuckLake as `me` (shared lake stays read-only)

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
    c.execute("SET VARIABLE closed_days = ?::DATE[]", [closed])
    c.execute("SET VARIABLE live_days = ?::DATE[]", [live])
    ids = _q(c, "SELECT name, channel_id, packet FROM channels")
    name_to_id = "MAP {" + ", ".join(f"'{n}': {i}" for n, i, _ in ids) + "}"
    id_to_pkt = "MAP {" + ", ".join(f"{i}: {p}" for _, i, p in ids) + "}"
    root = f"{keys.ROOT}"
    ds = config.DATASET
    files = (lambda pk: f"""CASE WHEN t1::TIMESTAMP - t0::TIMESTAMP > INTERVAL {LONG_SPAN_DAYS} DAY
        THEN [error('span longer than {LONG_SPAN_DAYS} days: use rollup(), a derived table, or run it month by month')]
        ELSE flatten([CASE
          WHEN list_contains(getvariable('closed_days'), d::DATE)
            THEN [printf('{root}/telemetry/{ds}/day=%s/packet=%03d/data.parquet', strftime(d, '%Y-%m-%d'), p) FOR p IN {pk}]
          WHEN list_contains(getvariable('live_days'), d::DATE)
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
                         IF list_contains(getvariable('closed_days'), d::DATE)]) r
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
