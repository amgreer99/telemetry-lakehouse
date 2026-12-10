"""Catalog layout of the shared lake and the writer's catalog calls (D3, D4). Table-format calls live here."""
from .sim import DICT_DDL

TELEMETRY_DDL = """channel_id INTEGER, scet TIMESTAMP, ert TIMESTAMP, dn BIGINT, eu DOUBLE, status UTINYINT, alarm UTINYINT,
  src UTINYINT, dict_version SMALLINT, loaded_at TIMESTAMP"""
# src: 0 = Kafka (realtime), 1 = C2 file, 2 = replay. Replay beats C2 file beats Kafka.
ROLLUP_DDL = """channel_id INTEGER, bucket TIMESTAMP, n INTEGER, t_first TIMESTAMP, eu_first DOUBLE, t_min TIMESTAMP, eu_min DOUBLE,
  t_max TIMESTAMP, eu_max DOUBLE, t_last TIMESTAMP, eu_last DOUBLE, eu_avg DOUBLE, alarm_max UTINYINT, loaded_at TIMESTAMP"""

SCHEMAS = ["tlm", "ref", "ops", "derived", "detect", "reports"]

TABLES = {
    "tlm.telemetry": TELEMETRY_DDL,               # files registered from static keys (closed days) and live batches
    "tlm.rollup_60s": ROLLUP_DDL,                 # M4 rollups (first/min/max/last with their times)
    "tlm.rollup_1h": ROLLUP_DDL,
    "ref.channels": DICT_DDL,                     # the dictionary, versioned by dict_version
    "ref.passes": "pass_id VARCHAR, station VARCHAR, aos TIMESTAMP, los TIMESTAMP, duration_s INTEGER",
    # D15: runs and annotations as small shared-lake tables
    "ref.runs": "run_id VARCHAR, name VARCHAR, kind VARCHAR, t_start TIMESTAMP, t_end TIMESTAMP, owner VARCHAR, notes VARCHAR",
    "ref.annotations": """annotation_id VARCHAR, channel VARCHAR, t_start TIMESTAMP, t_end TIMESTAMP, author VARCHAR,
                          text VARCHAR, tags VARCHAR[], created_at TIMESTAMP""",
    # writer bookkeeping
    "ops.day_state": "dataset VARCHAR, day DATE, state VARCHAR, files INTEGER, rows BIGINT, updated_at TIMESTAMP",
    "ops.kafka_offsets": "topic VARCHAR, part INTEGER, next_offset BIGINT, updated_at TIMESTAMP",
}


def create(c, alias="lake"):
    for s in SCHEMAS:
        c.execute(f"CREATE SCHEMA IF NOT EXISTS {alias}.{s}")
    for name, ddl in TABLES.items():
        c.execute(f"CREATE TABLE IF NOT EXISTS {alias}.{name} ({ddl})")


def register(c, path, table="telemetry", schema="tlm", alias="lake"):
    """Register an existing Parquet file (written by us at a static key) without rewriting it."""
    c.execute(f"CALL ducklake_add_data_files('{alias}', '{table}', '{path}', schema => '{schema}')").fetchall()


def commit_message(c, author, message, alias="lake"):
    c.execute(f"CALL {alias}.set_commit_message(?, ?)", [author, message]).fetchall()
