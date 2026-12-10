"""DuckDB connections with the extensions and S3 secret the lake needs. All table-format calls go through here
and lakecore.catalog, so a later move to Iceberg changes these modules (D3)."""
import duckdb
from . import config


def connect(endpoint=None, threads=None, path=None):
    c = duckdb.connect(path) if path else duckdb.connect()
    for e in ("httpfs", "ducklake", "postgres_scanner"):
        c.execute(f"LOAD {e}")
    if threads:
        c.execute(f"SET threads={int(threads)}")
    c.execute(f"""CREATE OR REPLACE SECRET lake_s3 (TYPE s3, KEY_ID '{config.S3_KEY}', SECRET '{config.S3_SECRET}',
                 ENDPOINT '{endpoint or config.S3_ENDPOINT}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    c.execute("SET TimeZone = 'UTC'")
    c.execute("SET parquet_metadata_cache = true")   # footer cache for long-lived processes (D10)
    return c


def attach_writer(c, alias="lake"):
    # Data inlining off: telemetry must never be inlined (D6); the small ref tables are fine without it.
    c.execute(f"ATTACH IF NOT EXISTS 'ducklake:postgres:{config.WRITER_DSN}' AS {alias} "
              f"(DATA_PATH '{config.DATA_PATH}', DATA_INLINING_ROW_LIMIT 0)")
    return c


def attach_reader(c, alias="lake"):
    c.execute(f"ATTACH IF NOT EXISTS 'ducklake:postgres:{config.READER_DSN}' AS {alias} (READ_ONLY)")
    return c
