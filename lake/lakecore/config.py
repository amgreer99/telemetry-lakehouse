"""Settings from the environment, with defaults that work inside the compose network."""
import os

PG_HOST = os.environ.get("PG_HOST", "127.0.0.1")
PG_PORT = os.environ.get("PG_PORT", "5433")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "127.0.0.1:7070")            # writers
S3_READ_ENDPOINT = os.environ.get("S3_READ_ENDPOINT", "127.0.0.1:8080")  # readers, through Apache
S3_KEY = os.environ.get("S3_KEY", "rootkey")
S3_SECRET = os.environ.get("S3_SECRET", "rootsecret123")
KAFKA = os.environ.get("KAFKA", "127.0.0.1:29092")
HISTORY_DAYS = int(os.environ.get("HISTORY_DAYS", "7"))

BUCKET = "lake"
SCOPE = "flight"                     # <scope> comes first in every key: permissions are granted by prefix
DATASET = "flight"                   # one dataset family in the demo (realtime + replay of one spacecraft)
DATA_PATH = f"s3://{BUCKET}/{SCOPE}/"  # DuckLake data path: catalog-managed tables land under <scope>/<schema>/

TOPIC_RT = "tlm.rt"
TOPIC_DICT = "tlm.dict"
INGEST_PARTITION = int(os.environ.get("LAKECTL_PARTITION", "0"))   # partition of TOPIC_RT this writer owns
FLUSH_S = float(os.environ.get("LAKECTL_FLUSH_S", "60"))          # live batch timer (ADR 0007: minute batches)
COMMIT_RETRIES = int(os.environ.get("LAKECTL_COMMIT_RETRIES", "20"))
MAX_ROWS = int(os.environ.get("LAKECTL_MAX_ROWS", "2000000"))              # a batch also closes at this many rows
POLL_MAX = int(os.environ.get("LAKECTL_POLL_MAX", "5000"))               # frames per Kafka poll; a batch can close only between polls

WRITER_DSN = f"dbname=lake host={PG_HOST} port={PG_PORT} user=lake_writer password=writer-demo"
READER_DSN = f"dbname=lake host={PG_HOST} port={PG_PORT} user=lake_reader password=reader-demo"


def personal_dsn(user):
    return f"dbname=lake_{user} host={PG_HOST} port={PG_PORT} user={user} password={user}-demo"
