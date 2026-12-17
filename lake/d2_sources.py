"""Sources for demo D2: the example lakehouse behind a query front (Quack or Flight SQL). SYNTHETIC DATA ONLY.

lakehouse-testbed's fronts (lakehouse_testbed.frontends) serve any function that returns (DuckDB connection, allowed
paths) with views `telemetry`, `dictionary` and `contact_plan`. These two put our stack behind them:

    python -m lakehouse_testbed.frontends.serve flightsql --source d2_sources:catalog --port 31338 --password ...
    python -m lakehouse_testbed.frontends.serve quack     --source d2_sources:keys    --port 9494  --token ...

* `catalog`: the DuckLake catalog (PostgreSQL) attached read-only as lake_reader, data read through Apache. The same
  views the D0 adapter uses for read="catalog".
* `keys`: no catalog for telemetry: the closed days' static keys computed from the dictionary key; only the contact
  plan comes from the catalog. The same files the D0 adapter's read="keys" opens for Q03-Q10 (Q01 and Q02 there go
  through telem() and chan(), which a front cannot offer to a SQL client without exposing macros).

The server process holds the S3 and catalog credentials; clients hold only the front's own credential. The allowed
path is the lake bucket, so client SQL cannot read server files or other buckets the S3 key could reach.
"""
import lakekit
from lakecore import config
from lakecore import keys as _keys


def _common(c):
    c.execute("CREATE OR REPLACE VIEW contact_plan AS SELECT * FROM lake.ref.passes")
    return c, [f"s3://{config.BUCKET}/"]


def catalog(threads=None):
    c = lakekit.connect(threads=threads)
    c.execute("CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM lake.tlm.telemetry")
    c.execute("CREATE OR REPLACE VIEW dictionary AS SELECT * FROM lake.ref.channels WHERE dict_version = 1")
    return _common(c)


def keys_source(threads=None):
    c = lakekit.connect(threads=threads)
    pk = [r[0] for r in c.execute("SELECT DISTINCT packet FROM channels ORDER BY 1").fetchall()]
    closed = c.execute("SELECT getvariable('closed_days')").fetchall()[0][0] or []
    files = [_keys.day_key(d, p) for d in closed for p in pk]
    if not files:
        raise RuntimeError("no closed days at static keys; load the dataset first")
    c.execute(f"CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM read_parquet({files!r})")
    c.execute("CREATE OR REPLACE VIEW dictionary AS SELECT * FROM channels")
    return _common(c)


keys = keys_source
