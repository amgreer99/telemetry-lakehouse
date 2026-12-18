"""Demo D7 adapters (SYNTHETIC DATA ONLY): the same telemetry files through two table formats and four engines.

The D0 stack holds the week in DuckLake (PostgreSQL catalog) at its static keys; testbed/d7/register_iceberg.py
registers those same files in an Iceberg SQL catalog. These adapters only read. `load` checks that the format holds
the dataset's rows and loads nothing (the files are already there, loaded once by close-day).

| adapter               | format   | engine                                       | how it finds the files                     |
|-----------------------|----------|----------------------------------------------|--------------------------------------------|
| IcebergDuckDB         | Iceberg  | DuckDB 2.0 iceberg extension (iceberg_scan)  | metadata.json location from the SQL catalog |
| IcebergPyIcebergDuckDB| Iceberg  | PyIceberg plans, DuckDB reads the Parquet    | PyIceberg scan planning per query          |
| TrinoIceberg          | Iceberg  | Trino 484 Iceberg connector, JDBC catalog    | Trino                                      |
| DataFusionDuckLake    | DuckLake | DataFusion 56 + datafusion-ducklake 0.10     | DuckLake catalog on PostgreSQL             |

Workload SQL: DuckDB paths use the testbed SQL with ::TIMESTAMPTZ removed (as the D0 adapter does: the lake stores
naive UTC). Trino and DataFusion use hand ports in sql/trino and sql/datafusion with the same meaning; the answer key
checks that.
"""
import json
import os
import subprocess
import tempfile
import time

import pyarrow.parquet as pq

import common

HERE = os.path.dirname(os.path.abspath(__file__))


def _params(params):
    p = dict(params)
    if "q02_channels" in p:
        p["q02_channels_tuple"] = "(" + ", ".join("'" + c.replace("'", "''") + "'" for c in p["q02_channels"]) + ")"
    return p


def _testbed_sql(qid, params):
    from lakehouse_testbed.adapters.duckdb_parquet import render, sql_text
    return render(sql_text(qid).replace("::TIMESTAMPTZ", ""), params)


def _port_sql(dialect, qid, params):
    from lakehouse_testbed.adapters.duckdb_parquet import render
    with open(os.path.join(HERE, "sql", dialect, f"{qid}.sql")) as f:
        return render(f.read(), _params(params))


def _iceberg_rows():
    t = common.catalog(read=True).load_table("tlm.telemetry")
    return sum(int(x.file.record_count) for x in t.scan().plan_files())


class _Base:
    feeds = ("history",)
    timings = None

    def load(self, data_dir, manifest):
        want = manifest.get("rows")
        got = self._rows()
        if want and got != want:
            raise RuntimeError(f"{self.name}: format holds {got:,} rows, dataset has {want:,}; run register_iceberg.py")

    def close(self):
        pass


class IcebergDuckDB(_Base):
    name = "iceberg-duckdb"

    def __init__(self, threads=None, memory_limit=None):
        import duckdb
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone = 'UTC'; LOAD httpfs; LOAD avro; LOAD iceberg")
        if threads:
            self.con.execute(f"SET threads = {int(threads)}")
        if memory_limit:
            self.con.execute(f"SET memory_limit = '{memory_limit}'")
        common.duck_s3(self.con)
        import psycopg2
        self.pg = psycopg2.connect(host="127.0.0.1", port=5433, dbname=common.ICEBERG_DB, user="lake_writer",
                                   password="writer-demo")
        self.pg.autocommit = True
        self.loc = {}

    def _rows(self):
        return _iceberg_rows()

    def _views(self):
        """Look up each table's current metadata.json (what a catalog call returns) and point a view at it."""
        with self.pg.cursor() as cur:
            cur.execute("SELECT table_namespace || '.' || table_name, metadata_location FROM iceberg_tables "
                        "WHERE catalog_name = 'd7'")
            cur_loc = dict(cur.fetchall())
        for view, name in (("telemetry", "tlm.telemetry"), ("dictionary", "ref.dictionary"),
                           ("contact_plan", "ref.contact_plan")):
            if self.loc.get(name) != cur_loc[name]:
                cols = "channel_id, scet, ert, dn, eu" if view == "telemetry" else "*"
                self.con.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT {cols} FROM iceberg_scan('{cur_loc[name]}')")
                self.loc[name] = cur_loc[name]

    def connect(self):
        self._views()

    def run(self, qid, params):
        self._views()
        return self.con.sql(_testbed_sql(qid, params)).to_arrow_table()


class IcebergPyIcebergDuckDB(_Base):
    """PyIceberg plans (catalog lookup, manifests, partition pruning by the query's time window when it has one)."""
    name = "iceberg-pyiceberg-duckdb"

    def __init__(self, threads=None, memory_limit=None):
        import duckdb
        self.cat = common.catalog(read=True)
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone = 'UTC'; LOAD httpfs")
        if threads:
            self.con.execute(f"SET threads = {int(threads)}")
        common.duck_s3(self.con)
        self.plan_s = []

    def _rows(self):
        return _iceberg_rows()

    def _files(self, name, row_filter=None):
        t = self.cat.load_table(name)
        tasks = list(t.scan(row_filter=row_filter).plan_files() if row_filter is not None else t.scan().plan_files())
        if any(x.delete_files for x in tasks):
            raise RuntimeError(f"{name} has delete files; reading only the data files would be wrong")
        return [x.file.file_path for x in tasks]

    def connect(self):
        pass

    def run(self, qid, params):
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan, LessThanOrEqual
        import datetime as dt

        def ts(ms):
            return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).replace(tzinfo=None).isoformat()
        flt = None
        for q, a, b in (("Q01", "q01_t0_ms", "q01_t1_ms"), ("Q02", "q02_t0_ms", "q02_t1_ms")):
            if qid == q:
                flt = And(GreaterThanOrEqual("scet", ts(params[a])), LessThan("scet", ts(params[b])))
        if qid == "Q04":
            flt = LessThanOrEqual("scet", ts(params["q04_asof_ms"]))
        t = time.perf_counter()
        tf = self._files("tlm.telemetry", flt)
        df, cf = self._files("ref.dictionary"), self._files("ref.contact_plan")
        self.plan_s.append((qid, time.perf_counter() - t, len(tf)))
        self.con.execute(f"CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM read_parquet({tf!r})")
        self.con.execute(f"CREATE OR REPLACE VIEW dictionary AS SELECT * FROM read_parquet({df!r})")
        self.con.execute(f"CREATE OR REPLACE VIEW contact_plan AS SELECT * FROM read_parquet({cf!r})")
        return self.con.sql(_testbed_sql(qid, params)).to_arrow_table()

    def stats(self):
        return dict(plan_s=[(q, round(s, 4), n) for q, s, n in self.plan_s[-20:]])


class TrinoIceberg(_Base):
    name = "trino-iceberg"

    def __init__(self, threads=None, memory_limit=None, catalog="ice", port=8091):
        import trino
        self.conn = trino.dbapi.connect(host="127.0.0.1", port=port, user="d7", catalog=catalog, schema="tlm",
                                        timezone="UTC")
        self.catalog = catalog

    def _rows(self):
        return _iceberg_rows()

    def connect(self):
        self._q("SELECT 1")

    def _q(self, sql):
        cur = self.conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        return cur.description, rows

    def run(self, qid, params):
        import pyarrow as pa
        c = self.catalog
        body = _port_sql("trino", qid, params)
        sql = (f"WITH telemetry AS (SELECT channel_id, scet, ert, dn, eu FROM {c}.tlm.telemetry), "
               f"dictionary AS (SELECT * FROM {c}.ref.dictionary), contact_plan AS (SELECT * FROM {c}.ref.contact_plan) ")
        body = "\n".join(l for l in body.splitlines() if not l.startswith("--"))
        if body.lstrip().upper().startswith("WITH "):
            sql += ", " + body.lstrip()[5:]
        else:
            sql += body
        desc, rows = self._q(sql)
        names = [d[0] for d in desc]
        return pa.table({n: [r[i] for r in rows] for i, n in enumerate(names)}) if rows else \
            pa.table({n: pa.array([], pa.null()) for n in names})


class DataFusionDuckLake(_Base):
    """DataFusion through datafusion-ducklake, reading our DuckLake catalog (PostgreSQL, as lake_reader) and the files
    through Apache. Runs as a child process (df_ducklake, a Rust binary); each query's result comes back as Parquet."""
    name = "datafusion-ducklake"
    BIN = os.path.join(HERE, "df_ducklake", "target", "release", "d7-df-ducklake")

    def __init__(self, threads=None, memory_limit=None, refresh=True):
        self.refresh = refresh
        self.tmp = tempfile.mkdtemp(prefix="d7-df-")
        self.p = subprocess.Popen([self.BIN, common.DUCKLAKE_PG_URL, common.S3_READ, "lake", common.S3_KEY,
                                   common.S3_SECRET, str(threads or 0)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  text=True, bufsize=1)
        self.ready = json.loads(self.p.stdout.readline())
        self.engine = []

    def _rows(self):
        return int(common.psql("SELECT sum(record_count) FROM ducklake_data_file f JOIN ducklake_table t USING (table_id) "
                               "WHERE t.table_name = 'telemetry' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL"))

    def connect(self):
        pass

    def ask(self, sql, out=None):
        out = out or os.path.join(self.tmp, "r.parquet")
        self.p.stdin.write(json.dumps(dict(sql=sql, out=out, refresh=self.refresh)) + "\n")
        self.p.stdin.flush()
        r = json.loads(self.p.stdout.readline())
        if "error" in r:
            raise RuntimeError(r["error"])
        return r, out

    def run(self, qid, params):
        r, out = self.ask(_port_sql("datafusion", qid, params))
        self.engine.append(dict(qid=qid, **r))
        return pq.read_table(out)

    def stats(self):
        return dict(ready=self.ready, engine=self.engine[-20:])

    def close(self):
        self.p.stdin.close()
        self.p.wait(timeout=30)
