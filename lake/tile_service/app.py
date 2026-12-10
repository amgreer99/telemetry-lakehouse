"""Tile service (D10): cacheable Arrow M4 tiles for Open MCT, read from the static keys with no catalog.

Endpoints (all GET, all cacheable, no SQL from the browser):
  /api/v1/tile/<channel name>/<level>/<index>.arrow   fixed time tile = 1000 buckets of width LEVELS[level];
        tile i covers [i*span, (i+1)*span) in epoch ms, so every display asking for the same view asks for the same URL
        and Apache's cache collapses them. Body: Arrow IPC stream, one row per bucket: t_first, v_first, t_min, v_min,
        t_max, v_max, t_last, v_last, n. Level 'raw' returns raw points (t, v, alarm) for 10-minute tiles.
        Buckets of 60 s or more read the stored M4 rollups for closed days; open days are computed from base data.
  /api/v1/latest?ch=A,B          last value per channel from the open day
  /api/v1/dictionary             channels, units, enum labels and limits (Open MCT's object and limit providers)
  /api/v1/stats                  tiles computed, by source
ETag: closed tile = identity only (a closed day only changes on a rare reprocess, which restarts this service);
live tile = identity + the live batch listing it was computed from.
"""
import collections
import datetime as dt
import io
import json
import threading
import time

import pyarrow as pa
import pyarrow.ipc as ipc
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

import lakekit
from lakecore import config, keys

TILE_BUCKETS = 1000
LEVELS = {"100ms": 100, "1s": 1_000, "10s": 10_000, "1m": 60_000, "10m": 600_000, "1h": 3_600_000}
RAW_TILE_MS = 600_000
CLOSED_SMAXAGE, LIVE_SMAXAGE = 86400, 2
ARROW = "application/vnd.apache.arrow.stream"

_lock = threading.Lock()
_con = lakekit.connect(catalog=False, threads=4)   # a key reader: no catalog at all
_names = {r[0]: r[1] for r in _con.execute("SELECT name, channel_id FROM channels").fetchall()}
STATS = collections.Counter()


class Days:
    """Which days are closed and what the open day's batch listing is; re-listed every 2 s (one LIST)."""
    def __init__(self):
        self.closed, self.live, self.live_sig = set(), set(), ""
        self.refresh()
        threading.Thread(target=self.loop, daemon=True).start()

    def refresh(self):
        with _lock:
            lakekit.refresh(_con)
            self.closed = set(_con.execute("SELECT unnest(getvariable('closed_days'))").fetchall())
            self.closed = {r[0] for r in self.closed}
            self.live = {r[0] for r in _con.execute("SELECT unnest(getvariable('live_days'))").fetchall()}
            files = _con.execute(f"SELECT count(*), max(file) FROM glob('{keys.ROOT}/live/{config.DATASET}/day=*/*.parquet')").fetchall()[0]
            self.live_sig = f"{files[0]}-{(files[1] or '').rsplit('/', 1)[-1][:25]}"

    def loop(self):
        while True:
            time.sleep(2)
            try:
                self.refresh()
            except Exception as e:      # keep serving with the old listing
                print("refresh failed:", e, flush=True)


DAYS = Days()


def _day(ms):
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).date()


def _ts(ms):
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).replace(tzinfo=None)


def arrow_bytes(tbl):
    tbl = tbl.combine_chunks()
    sink = io.BytesIO()
    with ipc.new_stream(sink, tbl.schema) as w:
        w.write_table(tbl)
    return sink.getvalue()


M4 = """SELECT (t - {t0}) // {bw} AS b,
          min(t) AS t_first, arg_min(v, t) AS v_first, arg_min(t, [v, t]) AS t_min, min(v) AS v_min,
          arg_max(t, [v, -t]) AS t_max, max(v) AS v_max, max(t) AS t_last, arg_max(v, t) AS v_last, count(*)::BIGINT AS n
        FROM ({points}) GROUP BY b ORDER BY b"""


def tile_m4(name, t0, t1, bw):
    cid = _names[name]
    d0, d1 = _day(t0), _day(t1 - 1)
    days = [d0 + dt.timedelta(days=i) for i in range((d1 - d0).days + 1)]
    closed = [d for d in days if d in DAYS.closed]
    open_ = [d for d in days if d not in DAYS.closed]
    parts = []
    if bw >= 60_000 and closed:
        level = "1h" if bw >= 3_600_000 else "60s"
        files = [keys.rollup_key(level, d) for d in closed]
        # each stored M4 bucket contributes its four points; M4 of M4 points keeps the extremes and their times
        parts.append(f"""SELECT epoch_ms(unnest([t_first, t_min, t_max, t_last])) AS t, unnest([eu_first, eu_min, eu_max, eu_last]) AS v
                         FROM read_parquet({files!r}) WHERE channel_id = {cid}
                           AND bucket >= '{_ts(t0)}'::TIMESTAMP - INTERVAL 1 HOUR AND bucket < '{_ts(t1)}'::TIMESTAMP""")
        STATS["tile_rollup"] += 1
        base_days = [d for d in open_ if d in DAYS.live]
    else:
        base_days = [d for d in days if d in DAYS.closed or d in DAYS.live]
    if base_days:
        day_ms = lambda d: int(dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc).timestamp() * 1000)
        b0 = max(t0, day_ms(base_days[0]))
        b1 = min(t1, day_ms(base_days[-1]) + 86_400_000)
        parts.append(f"""SELECT epoch_ms(scet) AS t, coalesce(eu, dn::DOUBLE) AS v
                         FROM telem({cid}, '{_ts(b0)}'::TIMESTAMP, '{_ts(b1)}'::TIMESTAMP)""")
        STATS["tile_base"] += 1
    if not parts:
        return empty(False)
    pts = " UNION ALL ".join(parts)
    pts = f"SELECT * FROM ({pts}) WHERE t >= {t0} AND t < {t1}"
    return _con.sql(M4.format(t0=t0, bw=bw, points=pts)).to_arrow_table()


def tile_raw(name, t0, t1):
    cid = _names[name]
    return _con.sql(f"""SELECT epoch_ms(scet) AS t, coalesce(eu, dn::DOUBLE) AS v, alarm
        FROM telem({cid}, '{_ts(t0)}'::TIMESTAMP, '{_ts(t1)}'::TIMESTAMP) ORDER BY scet""").to_arrow_table()


def empty(raw):
    if raw:
        return pa.table({"t": pa.array([], pa.int64()), "v": pa.array([], pa.float64()), "alarm": pa.array([], pa.uint8())})
    cols = {"b": pa.int64(), "t_first": pa.int64(), "v_first": pa.float64(), "t_min": pa.int64(), "v_min": pa.float64(),
            "t_max": pa.int64(), "v_max": pa.float64(), "t_last": pa.int64(), "v_last": pa.float64(), "n": pa.int64()}
    return pa.table({k: pa.array([], t) for k, t in cols.items()})


_memo = collections.OrderedDict()


def tile(request):
    name, level, idx_s = request.path_params["name"], request.path_params["level"], request.path_params["idx"]
    if name not in _names:
        return Response("unknown channel", 404)
    idx = int(idx_s)
    if level == "raw":
        span, bw = RAW_TILE_MS, None
    elif level in LEVELS:
        bw = LEVELS[level]; span = bw * TILE_BUCKETS
    else:
        return Response("unknown level", 400)
    t0, t1 = idx * span, (idx + 1) * span
    d0, d1 = _day(t0), _day(t1 - 1)
    closed = all((d0 + dt.timedelta(days=i)) in DAYS.closed for i in range((d1 - d0).days + 1))
    etag = f'W/"{name}/{level}/{idx}@{"closed" if closed else DAYS.live_sig}"'
    hdrs = {"ETag": etag, "Cache-Control": f"public, s-maxage={CLOSED_SMAXAGE if closed else LIVE_SMAXAGE}, max-age=0",
            "X-Tile-Range": f"{t0}-{t1}"}
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=hdrs)
    body = _memo.get(etag)
    if body is None:
        t = time.time()
        with _lock:
            try:
                tbl = tile_raw(name, t0, t1) if bw is None else tile_m4(name, t0, t1, bw)
            except Exception as e:
                if "needs at least one file" not in str(e):
                    raise
                tbl = empty(bw is None)      # no data in this range
        body = arrow_bytes(tbl)
        STATS["computed"] += 1
        hdrs["X-Compute-Ms"] = f"{(time.time() - t) * 1000:.1f}"
        _memo[etag] = body
        while len(_memo) > 5000:
            _memo.popitem(last=False)
    else:
        STATS["memo_hit"] += 1
    return Response(body, media_type=ARROW, headers=hdrs)


def latest(request):
    chans = [c for c in request.query_params.get("ch", "").split(",") if c in _names]
    if not chans:
        return Response(arrow_bytes(pa.table({"name": pa.array([], pa.string())})), media_type=ARROW)
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    with _lock:
        tbl = _con.sql(f"""SELECT name, epoch_ms(max(scet)) AS t, arg_max(value, scet) AS v, arg_max(alarm, scet) AS alarm
            FROM chan(?, '{now - dt.timedelta(minutes=10)}'::TIMESTAMP, '{now + dt.timedelta(minutes=1)}'::TIMESTAMP) GROUP BY name""",
                       params=[chans]).to_arrow_table()
    return Response(arrow_bytes(tbl), media_type=ARROW, headers={"Cache-Control": "public, s-maxage=1, max-age=0"})


def dictionary(request):
    with _lock:
        r = _con.execute("""SELECT channel_id, name, subsystem, packet, type, units, labels, warn_lo, warn_hi, crit_lo, crit_hi,
                                   rate_hz, description FROM channels ORDER BY subsystem, channel_id""")
        cols = [d[0] for d in r.description]
        rows = [dict(zip(cols, x)) for x in r.fetchall()]
    return JSONResponse(rows, headers={"Cache-Control": "public, s-maxage=60, max-age=60"})


def stats(request):
    return JSONResponse({**STATS, "closed_days": sorted(str(d) for d in DAYS.closed), "live": DAYS.live_sig},
                        headers={"Cache-Control": "no-store"})


app = Starlette(routes=[
    Route("/api/v1/tile/{name}/{level}/{idx:int}.arrow", tile),
    Route("/api/v1/latest", latest),
    Route("/api/v1/dictionary", dictionary),
    Route("/api/v1/stats", stats),
])
