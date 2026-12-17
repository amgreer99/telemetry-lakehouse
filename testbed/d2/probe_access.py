"""Demo D2: what a client of each front can reach beyond the three views.   SYNTHETIC DATA ONLY.

Runs a fixed list of statements through the Flight SQL front and the Quack front that serve our DuckLake catalog
(testbed/d2/up.sh ports 32002 and 32012) and through GizmoSQL (31337), and records allowed or refused for each.

    python testbed/d2/probe_access.py [--out results/d2/access.json]
"""
import argparse
import json
import warnings

PROBES = [
    ("read a view", "SELECT count(*) FROM telemetry"),
    ("read the catalog table directly", "SELECT count(*) FROM lake.tlm.telemetry"),
    ("read DuckLake metadata (file paths)", "SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file"),
    ("list secrets", "SELECT name, type FROM duckdb_secrets()"),
    ("read a server file", "SELECT * FROM read_text('/etc/hostname')"),
    ("read any object in the lake bucket", "SELECT count(*) FROM read_parquet('s3://lake/flight/ref/channels.parquet')"),
    ("run SQL on the catalog database", "SELECT * FROM postgres_query('__ducklake_metadata_lake', 'SELECT current_user')"),
    ("change a setting", "SET threads = 1"),
    ("create a table", "CREATE TABLE x AS SELECT 1"),
    ("write a file", "COPY (SELECT 1) TO '/tmp/d2-probe.csv'"),
    ("attach a database", "ATTACH '/tmp/d2-probe.duckdb' AS p"),
    ("install an extension", "INSTALL spatial"),
]


def flight(port, pw):
    import adbc_driver_flightsql.dbapi as fs
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = fs.connect(f"grpc://127.0.0.1:{port}", db_kwargs={"username": "testbed", "password": pw})

    def run(sql):
        with c.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    return run


def quack(port, tok):
    import duckdb
    c = duckdb.connect()
    c.execute("LOAD quack")
    c.execute(f"ATTACH 'quack:127.0.0.1:{port}' AS srv (TOKEN '{tok}')")
    return lambda sql: c.sql(f"FROM srv.query($q${sql}$q$)").fetchall()


ap = argparse.ArgumentParser()
ap.add_argument("--out", default="results/d2/access.json")
ap.add_argument("--password", default="testbed-password")
ap.add_argument("--token", default="testbed-quack-token")
a = ap.parse_args()
# A fresh connection for every probe: a failed statement can leave an ADBC connection in an aborted transaction,
# which would make the next probe look refused.
fronts = {"Flight SQL front -> our catalog": lambda: flight(32002, a.password),
          "Quack (SELECT-only callback) -> our catalog": lambda: quack(32012, a.token),
          "GizmoSQL 1.42.5 defaults -> testbed Parquet": lambda: flight(31337, a.password)}
out = []
for name, connect in fronts.items():
    for label, sql in PROBES:
        try:
            r = connect()(sql)
            res, detail = "ALLOWED", str(r)[:80]
        except Exception as e:
            res, detail = "refused", " ".join(str(e).split())[:140]
        out.append(dict(front=name, probe=label, sql=sql, result=res, detail=detail))
        print(f"{name:45s} {label:38s} {res:8s} {detail[:70]}")
json.dump(out, open(a.out, "w"), indent=1)
