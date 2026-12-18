"""Demo D7 shared settings (SYNTHETIC DATA ONLY): the D0 stack's endpoints plus an Iceberg SQL catalog that lives in
its own PostgreSQL database (`iceberg_d7`) beside the DuckLake catalog. Iceberg metadata goes under
s3://lake/iceberg-d7/, never under the telemetry prefix; the Iceberg tables point at the lake's own static-key files."""
import os
import subprocess

PG = dict(host="127.0.0.1", port=5433)
ICEBERG_DB = "iceberg_d7"
ICEBERG_URI = f"postgresql+psycopg2://lake_writer:writer-demo@127.0.0.1:5433/{ICEBERG_DB}"
ICEBERG_JDBC = f"jdbc:postgresql://postgres:5432/{ICEBERG_DB}"        # from inside the Docker network (Trino)
WAREHOUSE = "s3://lake/iceberg-d7"
S3_WRITE = "http://127.0.0.1:7070"   # Versity, writers
S3_READ = "http://127.0.0.1:8080"    # Apache front door, readers
S3_KEY, S3_SECRET = "rootkey", "rootsecret123"
DUCKLAKE_PG_URL = "postgresql://lake_reader:reader-demo@127.0.0.1:5433/lake"


def psql(sql, db="lake"):
    return subprocess.run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-Atc", sql],
                          cwd=os.path.join(os.path.dirname(__file__), "..", ".."), check=True, capture_output=True,
                          text=True).stdout.strip()


def catalog(read=False):
    from pyiceberg.catalog.sql import SqlCatalog
    return SqlCatalog("d7", uri=ICEBERG_URI, warehouse=WAREHOUSE, **{
        "s3.endpoint": S3_READ if read else S3_WRITE, "s3.access-key-id": S3_KEY, "s3.secret-access-key": S3_SECRET,
        "s3.region": "us-east-1", "s3.path-style-access": "true"})


def duck_s3(con, endpoint=S3_READ):
    host = endpoint.split("://")[1]
    con.execute(f"""CREATE OR REPLACE SECRET d7s3 (TYPE s3, KEY_ID '{S3_KEY}', SECRET '{S3_SECRET}', REGION 'us-east-1',
                    ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false)""")
