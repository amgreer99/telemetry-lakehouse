"""Live-edge service (D9): consumes tlm.rt, keeps the last ~2 h per channel in RAM, pushes new points to
displays over Server-Sent Events. On start it refills the ring from Kafka (no Redis, no hot store).

  /live/v1/stream            SSE. event "points": {"NAME": [[t_ms, value], ...], ...} every 250 ms;
                             event "alert": a provisional live-rule alert
  /live/v1/recent?ch=NAME&since=<ms>    JSON points from the ring (the plugin uses it to fill the seam with the lake)
  /live/v1/alerts            recent provisional alerts
  /live/v1/status            ring size, last frame time, lag

Live rule (provisional, D9, D11): PWR_BUS_V above 29.2 V for at least 30 s. The record of a detection is the
dbt model detect.det_threshold, which also sees replay; this rule only sees what came over the realtime link.
"""
import asyncio
import collections
import contextlib
import json
import threading
import time

from confluent_kafka import Consumer, TopicPartition
from starlette.applications import Starlette
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route

from lakecore import config, frames

RING_MS = 2 * 3600 * 1000
ring = collections.defaultdict(collections.deque)      # name -> deque[(t_ms, value)]
names = {}                                             # channel_id -> name
pending = collections.defaultdict(list)                # name -> new points since the last SSE flush
alerts = collections.deque(maxlen=200)
state = {"last_scet": None, "frames": 0, "parked": 0, "started": time.time()}
lock = threading.Lock()
subscribers = set()

RULE = {"channel": "PWR_BUS_V", "above": 29.2, "min_s": 30}
_rule = {"since": None, "fired": False}


def live_rule(name, t, v):
    if name != RULE["channel"]:
        return
    if v > RULE["above"]:
        if _rule["since"] is None:
            _rule["since"], _rule["fired"] = t, False
        elif not _rule["fired"] and t - _rule["since"] >= RULE["min_s"] * 1000:
            _rule["fired"] = True
            a = {"rule": f"{name} > {RULE['above']} for {RULE['min_s']} s", "channel": name, "t_start": _rule["since"],
                 "t_fired": t, "value": v, "provisional": True}
            alerts.append(a)
            pending["__alert__"].append(a)
    else:
        _rule["since"] = None


def load_layouts(layouts):
    c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "live-edge-dict", "enable.auto.commit": False})
    lo, hi = c.get_watermark_offsets(TopicPartition(config.TOPIC_DICT, 0), timeout=10)
    if hi > lo:
        c.assign([TopicPartition(config.TOPIC_DICT, 0, lo)])
        got = 0
        while got < hi - lo:
            for m in c.consume(1000, timeout=2.0):
                got += 1
                if m.error() or m.value() is None or b"manifest" in m.key():
                    continue
                lay = frames.Layout.from_json(m.value())
                layouts[lay.layout_id] = lay
                for ch in lay.channels:
                    names[ch["channel_id"]] = ch["name"]
    c.close()


def consume():
    layouts = {}
    while True:
        try:
            load_layouts(layouts)
            break
        except Exception as e:
            print("waiting for Kafka:", e, flush=True); time.sleep(3)
    c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "live-edge", "enable.auto.commit": False})
    # refill: start at the first frame whose ERT is within the ring window
    tp = c.offsets_for_times([TopicPartition(config.TOPIC_RT, 0, int(time.time() * 1000) - RING_MS)], timeout=10)[0]
    start = tp.offset if tp.offset >= 0 else TopicPartition(config.TOPIC_RT, 0).offset
    c.assign([TopicPartition(config.TOPIC_RT, 0, start if start >= 0 else 0)])
    print(f"live edge: refilling from offset {start}", flush=True)
    parked = []
    while True:
        msgs = c.consume(2000, timeout=0.2)
        if not msgs and not parked:
            continue
        with lock:
            for m in parked + [m for m in msgs if not m.error()]:
                d = frames.decode(m.value(), layouts)
                if d is None:
                    parked.append(m); state["parked"] = len(parked); continue
                lay, scet, dn, eu = d
                for k, ch in enumerate(lay.channels):
                    v = float(eu[k]) if ch["type"] == "FLOAT" else int(dn[k])
                    n = ch["name"]
                    ring[n].append((scet, v))
                    pending[n].append((scet, v))
                    live_rule(n, scet, v)
                state["last_scet"] = scet
                state["frames"] += 1
            if len(parked) and any(frames.decode(p.value(), layouts) is None for p in parked):
                load_layouts(layouts)                     # unknown layout: re-read the dictionary, never guess
            parked = [p for p in parked if frames.decode(p.value(), layouts) is None]
            state["parked"] = len(parked)
            cutoff = (state["last_scet"] or 0) - RING_MS
            for dq in ring.values():
                while dq and dq[0][0] < cutoff:
                    dq.popleft()


async def broadcaster():
    while True:
        await asyncio.sleep(0.25)
        with lock:
            if not pending:
                continue
            batch = dict(pending)
            pending.clear()
        al = batch.pop("__alert__", [])
        msg = f"event: points\ndata: {json.dumps(batch, separators=(',', ':'))}\n\n"
        if len(msg) > 2_000_000:                          # catch-up burst: do not flood browsers
            msg = ""
        out = msg + "".join(f"event: alert\ndata: {json.dumps(a)}\n\n" for a in al)
        if out:
            for q in list(subscribers):
                if q.qsize() < 100:
                    q.put_nowait(out)


async def stream(request):
    q = asyncio.Queue()
    subscribers.add(q)

    async def gen():
        try:
            yield ": connected\n\n"
            while True:
                try:
                    yield await asyncio.wait_for(q.get(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            subscribers.discard(q)
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


def recent(request):
    ch = request.query_params.get("ch", "")
    since = int(request.query_params.get("since", "0"))
    with lock:
        pts = [p for p in ring.get(ch, ()) if p[0] > since]
    return JSONResponse(pts, headers={"Cache-Control": "no-store"})


def get_alerts(request):
    return JSONResponse(list(alerts), headers={"Cache-Control": "no-store"})


def status(request):
    with lock:
        n = sum(len(d) for d in ring.values())
        last = state["last_scet"]
    return JSONResponse({"channels": len(ring), "points_in_ring": n, "frames": state["frames"], "parked": state["parked"],
                         "last_scet_ms": last, "lag_s": round(time.time() - last / 1000, 2) if last else None,
                         "subscribers": len(subscribers)}, headers={"Cache-Control": "no-store"})


@contextlib.asynccontextmanager
async def lifespan(app):
    threading.Thread(target=consume, daemon=True).start()
    task = asyncio.get_running_loop().create_task(broadcaster())
    yield
    task.cancel()


app = Starlette(routes=[Route("/live/v1/stream", stream), Route("/live/v1/recent", recent),
                        Route("/live/v1/alerts", get_alerts), Route("/live/v1/status", status)],
                lifespan=lifespan)
