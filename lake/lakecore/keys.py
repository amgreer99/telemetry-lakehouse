"""The static key layout (D1, D2). Anyone who knows the dictionary and a time range can compute these."""
import datetime as dt
from .config import BUCKET, SCOPE, DATASET

ROOT = f"s3://{BUCKET}/{SCOPE}"


def day_key(day, packet, dataset=DATASET):
    """Closed day: one file per (dataset, day, packet). Overwritten in place only on a rare reprocess."""
    return f"{ROOT}/telemetry/{dataset}/day={day}/packet={packet:03d}/data.parquet"


def live_prefix(day, dataset=DATASET):
    """Open day: minute batches, replaced when the day closes."""
    return f"{ROOT}/live/{dataset}/day={day}/"


def live_key(day, batch_id, dataset=DATASET):
    return f"{live_prefix(day, dataset)}{batch_id}.parquet"


def rollup_key(level, day, dataset=DATASET):
    # Production may use month=YYYY-MM rollup files; this writes one per day so a closed day is one write.
    return f"{ROOT}/rollups/{dataset}/level={level}/day={day}/data.parquet"


DICT_KEY = f"{ROOT}/ref/channels.parquet"     # the dictionary, readable with no catalog


def days(t0, t1):
    d = t0.date() if isinstance(t0, dt.datetime) else t0
    e = t1.date() if isinstance(t1, dt.datetime) else t1
    while d <= e:
        yield d
        d += dt.timedelta(days=1)
