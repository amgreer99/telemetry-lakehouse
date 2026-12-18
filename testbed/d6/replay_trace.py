"""D6 replay drill: one trace from producer to catalog commit, then the replay that closes the interval.   SYNTHETIC DATA ONLY.

    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 TESTBED_OTEL=1 PYTHONPATH=lake \
        python testbed/d6/replay_trace.py --data data/tiny-s0 --minutes 30 --out results/d6/replay_trace.json

Needs the D0 stack up with OTel on (COMPOSE_FILE=docker-compose.yml:testbed/d6/compose.lake-otel.yml) and the D6
side-stack (testbed/d6/compose.yml). Under one root span "replay drill":
  1. the testbed feeder publishes the first N minutes of the dataset as ADR 0008 frames (one PRODUCER span per
     minute of data, its traceparent in every frame's Kafka headers);
  2. the running `lakectl ingest` commits them as live batches: its CONSUMER span continues the first producer
     span it saw in the batch and links the rest;
  3. the dataset's own file for that interval goes in as a replay through the adapter's ingest_file, which runs
     close-day over the window (stage, write day x packet files, catalog commit, remove live batches, verify).
The script then reads the trace back from VictoriaTraces and checks that the interval holds exactly the dataset's
rows (the replay replaced the realtime rows, nothing added, nothing lost).
"""
import argparse
import datetime as dt
import glob
import json
import os
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, "lake"))
VT = "http://localhost:10428/select/jaeger/api"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--minutes", type=int, default=30)
    ap.add_argument("--out", required=True)
    ap.add_argument("--timeout", type=float, default=300)
    a = ap.parse_args()
    os.environ["OTEL_SERVICE_NAME"] = "testbed-harness"   # feeder and adapter run in this one process
    from lakecore import otel
    from lakehouse_testbed import feed, stream
    from lakehouse_testbed.generate import load_manifest
    from lakehouse_testbed.model import Spacecraft
    from lakehouse_testbed.scale import Scale
    from testbed_adapter import TelemetryLakehouse
    import duckdb

    if not otel.setup("testbed-harness"):
        sys.exit("set OTEL_EXPORTER_OTLP_ENDPOINT (and TESTBED_OTEL=1) first")
    man = load_manifest(a.data)
    sc = Spacecraft(Scale.from_dict(man["scale"]))
    t0 = sc.scale.start_ms
    t1 = t0 + a.minutes * 60_000
    files = sorted(glob.glob(os.path.join(os.path.abspath(a.data), "telemetry", "date=*", "*.parquet")))
    lo, hi = (dt.datetime.fromtimestamp(x / 1000, dt.timezone.utc).replace(tzinfo=None) for x in (t0, t1))
    expect = duckdb.sql(f"SELECT count(*) FROM read_parquet({files!r}) WHERE scet >= '{lo}' AND scet < '{hi}'").fetchall()[0][0]

    ad = TelemetryLakehouse(read="catalog")
    ad.setup(a.data, man)
    w = ad._writer()

    def rows_in_window():
        return w.execute("SELECT count(*) FROM lake.tlm.telemetry WHERE scet >= ? AND scet < ?", [lo, hi]).fetchall()[0][0]

    res = dict(minutes=a.minutes, window=[str(lo), str(hi)], dataset_rows_in_window=expect)
    with otel.span("replay drill", **{"lake.window.t0": str(lo), "lake.window.t1": str(hi)}) as root:
        trace_id = format(root.get_span_context().trace_id, "032x")
        sink = feed.make_sink("kafka-frames", bootstrap="localhost:29092", rt_topic="tlm.rt", dict_topic="tlm.dict")
        pacer = feed.Pacer("asap", sc.points_per_second)
        tf = time.time()
        r = feed.run(sc, stream.deliveries(sc, "clean", t0_ms=t0, t1_ms=t1, step_ms=60_000), sink, pacer)
        res.update(fed_rows=r["rows"], fed_frames=r["frames"], feed_s=round(time.time() - tf, 2))
        while time.time() - tf < a.timeout:          # realtime visible through lakectl's live batches
            n = rows_in_window()
            if n >= r["rows"]:
                break
            time.sleep(1)
        res.update(realtime_rows_visible=n, realtime_visible_s=round(time.time() - tf, 2))
        tr = time.time()
        meta = dict(t0_ms=t0, t1_ms=t1)
        replay = files[0]
        ad.ingest_file(replay, meta)
        res.update(replay_s=round(time.time() - tr, 2), rows_after_replay=rows_in_window())
    otel.flush()
    res["correct"] = res["rows_after_replay"] == expect
    res["trace_id"] = trace_id
    t, waited = None, time.time()
    while time.time() - waited < 120:                 # the Collector batches; VictoriaTraces indexes within ~30 s
        try:
            t = json.load(urllib.request.urlopen(f"{VT}/traces/{trace_id}"))["data"][0]
            if {"lakectl", "testbed-harness"} <= {v["serviceName"] for v in t["processes"].values()} and \
                    any(x["operationName"] == "close day" for x in t["spans"]):
                break
        except Exception:
            pass
        time.sleep(3)
    res["trace_seen_after_s"] = round(time.time() - waited, 1)
    try:
        procs = {k: v["serviceName"] for k, v in t["processes"].items()}
        by_id = {s["spanID"]: s for s in t["spans"]}
        def depth(s):
            d = 0
            while s.get("references"):
                parent = next((by_id.get(x["spanID"]) for x in s["references"] if x["refType"] == "CHILD_OF"), None)
                if parent is None:
                    break
                s, d = parent, d + 1
            return d
        res["spans"] = sorted(([procs[s["processID"]], s["operationName"], depth(s), round(s["duration"] / 1e3, 1)]
                               for s in t["spans"]), key=lambda x: (x[2], x[0], x[1]))
        res["span_count"] = len(t["spans"])
        res["services"] = sorted(set(procs.values()))
    except Exception as e:   # the trace is still in the other backends; report and go on
        res["trace_read_error"] = str(e)
    ad.close()
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    json.dump(res, open(a.out, "w"), indent=1, default=str)
    print(json.dumps({k: v for k, v in res.items() if k != "spans"}, default=str))


if __name__ == "__main__":
    main()
