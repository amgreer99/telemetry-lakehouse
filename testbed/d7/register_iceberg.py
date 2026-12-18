"""Demo D7 (SYNTHETIC DATA ONLY): register the lake's own telemetry files in an Iceberg table, without rewriting them.

    python testbed/d7/register_iceberg.py [--per-day]

Reads the current telemetry files from the DuckLake catalog (the static keys close-day wrote), creates
`tlm.telemetry` in an Iceberg SQL catalog on PostgreSQL (database iceberg_d7), partitioned by day(scet), and adds the
same files with PyIceberg `add_files` (one commit per day with --per-day, as close-day would, otherwise one commit).
The dictionary and contact plan are small and are written as Iceberg copies of ref.channels and ref.passes.
Prints one JSON line per commit and a summary.
"""
import json
import sys
import time

import duckdb
import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, TimestampType

import common

per_day = "--per-day" in sys.argv
if not common.psql(f"SELECT 1 FROM pg_database WHERE datname = '{common.ICEBERG_DB}'", "postgres"):
    common.psql(f"CREATE DATABASE {common.ICEBERG_DB} OWNER lake_writer", "postgres")

files = common.psql("""SELECT f.path FROM ducklake_data_file f JOIN ducklake_table t USING (table_id)
    WHERE t.table_name = 'telemetry' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL ORDER BY f.path""").split("\n")
days = {}
for f in files:
    days.setdefault(f.split("day=")[1][:10], []).append(f)

cat = common.catalog()
for ns in ("tlm", "ref"):
    cat.create_namespace_if_not_exists(ns)
for t in ("tlm.telemetry", "ref.dictionary", "ref.contact_plan"):
    if cat.table_exists(t):
        cat.purge_table(t) if False else cat.drop_table(t)   # drop only: data files are the lake's; never purge them

# Same column names and types as the files (uint8/int16 widen to Iceberg int); no field ids in the files, so readers
# map columns by name through schema.name-mapping.default, which add_files sets.
schema = Schema(
    NestedField(1, "channel_id", IntegerType(), required=False), NestedField(2, "scet", TimestampType(), required=False),
    NestedField(3, "ert", TimestampType(), required=False), NestedField(4, "dn", LongType(), required=False),
    NestedField(5, "eu", DoubleType(), required=False), NestedField(6, "status", IntegerType(), required=False),
    NestedField(7, "alarm", IntegerType(), required=False), NestedField(8, "src", IntegerType(), required=False),
    NestedField(9, "dict_version", IntegerType(), required=False), NestedField(10, "loaded_at", TimestampType(), required=False))
spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="scet_day"))
t0 = time.perf_counter()
tbl = cat.create_table("tlm.telemetry", schema=schema, partition_spec=spec,
                       properties={"commit.manifest.target-size-bytes": str(256 * 1024), "format-version": "2"})
create_s = time.perf_counter() - t0

commits = []
groups = [days[d] for d in sorted(days)] if per_day else [files]
for g in groups:
    t = time.perf_counter()
    tbl.add_files(g)
    commits.append(dict(files=len(g), s=round(time.perf_counter() - t, 3)))
    print(json.dumps(dict(event="add_files", **commits[-1])), flush=True)

# reference tables: copies of what the DuckLake reader sees
con = duckdb.connect()
con.execute("LOAD ducklake; LOAD postgres_scanner")
con.execute("ATTACH 'ducklake:postgres:dbname=lake host=127.0.0.1 port=5433 user=lake_reader password=reader-demo' "
            "AS lake (READ_ONLY, METADATA_SCHEMA 'public')")
common.duck_s3(con)
for name, sql in (("ref.dictionary", "SELECT * FROM lake.ref.channels WHERE dict_version = 1 ORDER BY channel_id"),
                  ("ref.contact_plan", "SELECT * FROM lake.ref.passes ORDER BY pass_id")):
    a = con.sql(sql).to_arrow_table()
    a = a.cast(pa.schema([f.with_type(pa.int32()) if f.type in (pa.int16(), pa.int8(), pa.uint8()) else f for f in a.schema]))
    r = cat.create_table(name, schema=a.schema)
    r.append(a)

tbl = cat.load_table("tlm.telemetry")
snaps = len(tbl.metadata.snapshots)
manifests = len(tbl.current_snapshot().manifests(tbl.io))
print(json.dumps(dict(event="summary", files=len(files), days=len(days), create_table_s=round(create_s, 3),
                      add_files_s=round(sum(c["s"] for c in commits), 3), commits=len(commits), snapshots=snaps,
                      manifests=manifests, metadata_location=tbl.metadata_location,
                      rows=sum(int(f.record_count) for f in tbl.scan().plan_files() for f in [f.file]))))
