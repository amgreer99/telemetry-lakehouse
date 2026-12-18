"""Ask each D6 backend the four questions about the writer: received, written, dropped, behind.   SYNTHETIC DATA ONLY.

    python testbed/d6/four_questions.py --minutes 30 --end 2026-12-18T05:42:00Z --out results/d6/four_questions.json

The same Collector fed all three, so the answers must agree; where they differ, the backend lost or mangled data.
Counters are cumulative per process (each lakectl container is a new series that starts at 0), so "total" is the sum
over series of the series' largest value in the window; PromQL backends get the same with max_over_time.
"""
import argparse
import json
import re
import subprocess
import time
import urllib.parse
import urllib.request
import base64

OO_AUTH = "Basic " + base64.b64encode(b"d6@example.com:D6-demo-pass!1").decode()

QUESTIONS = {   # name -> (OTel metric, kind) ; kind: sum = sum of per-series max, max = largest gauge value
    "received_rows": ("lake.ingest.rows_received", "sum"),
    "written_rows": ("lake.ingest.rows_written", "sum"),
    "sent_rows_by_feeder": ("testbed.feed.rows_sent", "sum"),
    "parked_frames": ("lake.ingest.frames_parked", "sum"),
    "feeder_delivery_errors": ("testbed.feed.delivery_errors", "sum"),
    "commit_conflicts": ("lake.catalog.commit_conflicts", "sum"),
    "max_messages_behind": ("lake.ingest.lag", "max"),
    "max_seconds_since_commit": ("lake.ingest.since_commit", "max"),
}
# Prometheus names as each backend spells them (VictoriaMetrics with -opentelemetry.usePrometheusNaming adds unit
# suffixes; OpenObserve replaces dots with underscores only)
VM_NAME = {"lake.ingest.rows_received": "lake_ingest_rows_received_total", "lake.ingest.rows_written": "lake_ingest_rows_written_total",
           "testbed.feed.rows_sent": "testbed_feed_rows_sent_total", "lake.ingest.frames_parked": "lake_ingest_frames_parked_total",
           "testbed.feed.delivery_errors": "testbed_feed_delivery_errors_total",
           "lake.catalog.commit_conflicts": "lake_catalog_commit_conflicts_total", "lake.ingest.lag": "lake_ingest_lag",
           "lake.ingest.since_commit": "lake_ingest_since_commit_seconds"}


END = None   # unix seconds the window ends at (default now)


def promql(base, expr, headers=None):
    url = f"{base}/api/v1/query?" + urllib.parse.urlencode({"query": expr, "time": int(END or time.time())})
    req = urllib.request.Request(url, headers=headers or {})
    t = time.perf_counter()
    d = json.load(urllib.request.urlopen(req, timeout=60))
    ms = (time.perf_counter() - t) * 1000
    r = d["data"]["result"]
    return (float(r[0]["value"][1]) if r else 0.0), ms


def ask_prom(base, name_of, minutes, headers=None):
    out = {}
    for q, (m, kind) in QUESTIONS.items():
        n = name_of(m)
        expr = (f"sum(max_over_time({n}[{minutes}m]))" if kind == "sum" else f"max(max_over_time({n}[{minutes}m]))")
        v, ms = promql(base, expr, headers)
        out[q] = dict(value=v, ms=round(ms, 1), query=expr)
    return out


def ask_duckdb(minutes):
    import duckdb
    log = subprocess.run(["docker", "logs", "d6obs-duckdb-otlp-1"], capture_output=True, text=True).stdout
    fp = re.findall(r"SSL_FINGERPRINT '([0-9A-F:]+)'", log)[-1]
    c = duckdb.connect()
    c.execute("LOAD quack")
    c.execute("CREATE SECRET (TYPE quack, TOKEN 'd6-demo-quack-token')")
    c.execute(f"ATTACH 'quack:127.0.0.1:9494' AS otel (TYPE quack, SSL_FINGERPRINT '{fp}')")
    out, end = {}, int(END or time.time())
    for q, (m, kind) in QUESTIONS.items():
        tbl = "otlp_metrics_sum" if kind == "sum" else "otlp_metrics_gauge"
        inner = f"""SELECT service_instance_id, metric_attributes, max(coalesce(double_value, int_value)) AS v
                    FROM otel.main.{tbl} WHERE name = '{m}' AND time_unix_nano >  to_timestamp({end - minutes * 60})::TIMESTAMP
                      AND time_unix_nano <= to_timestamp({end})::TIMESTAMP
                    GROUP BY ALL"""
        sql = f"SELECT coalesce({'sum' if kind == 'sum' else 'max'}(v), 0) FROM ({inner})"
        t = time.perf_counter()
        v = c.execute(sql).fetchall()[0][0]
        out[q] = dict(value=float(v), ms=round((time.perf_counter() - t) * 1000, 1), query=" ".join(sql.split()))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=60, help="window length")
    ap.add_argument("--end", default=None, help="window end, ISO UTC (default now)")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    global END
    if a.end:
        import datetime as dt
        END = dt.datetime.fromisoformat(a.end.replace("Z", "+00:00")).timestamp()
    res = {
        "victoriametrics": ask_prom("http://localhost:8428", VM_NAME.get, a.minutes),
        "openobserve": ask_prom("http://localhost:5080/api/default/prometheus", lambda m: m.replace(".", "_"), a.minutes,
                                {"Authorization": OO_AUTH}),
        "duckdb-otlp": ask_duckdb(a.minutes),
    }
    json.dump(res, open(a.out, "w"), indent=1)
    print(f"{'question':28s}" + "".join(f"{b:>18s}" for b in res))
    for q in QUESTIONS:
        print(f"{q:28s}" + "".join(f"{res[b][q]['value']:>18,.0f}" for b in res))
    print(f"{'median query ms':28s}" + "".join(
        f"{sorted(x['ms'] for x in res[b].values())[len(QUESTIONS) // 2]:>18.1f}" for b in res))


if __name__ == "__main__":
    main()
