"""What trace headers cost on the wire: the tiny tier into two fresh topics, without and with a traceparent header on
every frame, then the partition sizes Kafka reports (after its zstd batch compression).   SYNTHETIC DATA ONLY.

    PYTHONPATH=lake python testbed/d6/header_bytes.py --data data/tiny-s0 --out results/d6/header_bytes.json
"""
import argparse
import json
import os
import subprocess

from lakehouse_testbed import feed, stream
from lakehouse_testbed.generate import load_manifest
from lakehouse_testbed.model import Spacecraft
from lakehouse_testbed.scale import Scale

BS = "localhost:29092"


def topic_bytes(topic):
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-log-dirs.sh", "--bootstrap-server",
                        "localhost:9092", "--describe", "--topic-list", topic], capture_output=True, text=True)
    line = [x for x in r.stdout.splitlines() if x.startswith("{")][0]
    return sum(p["size"] for b in json.loads(line)["brokers"] for d in b["logDirs"] for p in d["partitions"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    sc = Spacecraft(Scale.from_dict(load_manifest(a.data)["scale"]))
    res = {}
    for label, on in (("no-headers", "0"), ("traceparent", "1")):
        os.environ["TESTBED_OTEL"] = on
        t = f"d6.bytes.{label}"
        sink = feed.make_sink("kafka-frames", bootstrap=BS, rt_topic=t, dict_topic=f"{t}.dict")
        r = feed.run(sc, stream.deliveries(sc, "clean", step_ms=60_000), sink, feed.Pacer("asap", sc.points_per_second))
        res[label] = dict(frames=r["frames"], rows=r["rows"], payload_bytes=r["sink_stats"]["bytes"], topic_bytes=topic_bytes(t))
    a0, a1 = res["no-headers"], res["traceparent"]
    res["extra_bytes_per_frame_on_disk"] = (a1["topic_bytes"] - a0["topic_bytes"]) / a0["frames"]
    res["extra_fraction_on_disk"] = a1["topic_bytes"] / a0["topic_bytes"] - 1
    json.dump(res, open(a.out, "w"), indent=1)
    print(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
