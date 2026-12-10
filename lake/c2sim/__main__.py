"""C2 simulator: the "C2 unpacker + producer" box of the design (D7, D8).

Publishes the dictionary layouts to the compacted tlm.dict topic first, then one typed frame per packet sample to
tlm.rt in real time (key = packet, Kafka timestamp = ERT). On a fresh start it first sends today's data from
00:00 UTC as a fast burst (as if the recorder were dumped over the realtime link), so today is complete in the
displays; after a restart it resumes from the last frame on the topic.

Demo simplification: the real link only carries realtime during ground contacts; this one streams continuously so
the displays always have something live.
"""
import datetime as dt
import time

import numpy as np
from confluent_kafka import Consumer, Producer, TopicPartition

from lakecore import config, duck, frames, sim


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def last_scet_on_topic():
    c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "c2sim-probe", "enable.auto.commit": False})
    lo, hi = c.get_watermark_offsets(TopicPartition(config.TOPIC_RT, 0), timeout=10)
    out = None
    if hi > lo:
        c.assign([TopicPartition(config.TOPIC_RT, 0, hi - 1)])
        for _ in range(20):
            m = c.poll(1.0)
            if m is not None and not m.error():
                out = frames.header(m.value())[4]
                break
    c.close()
    return out


def main():
    con = duck.connect(threads=2)
    sim.install(con)
    sim.load_dictionary(con)
    rows = [dict(zip([d[0] for d in con.description], r)) for r in con.execute("SELECT * FROM sim_dict").fetchall()]
    layouts = frames.layouts_from_dictionary(rows, sim.DICT_VERSION)
    prod = Producer({"bootstrap.servers": config.KAFKA, "linger.ms": 25, "compression.type": "zstd",
                     "queue.buffering.max.messages": 2_000_000})
    # layouts go out BEFORE any frame that uses them
    for p, lay in layouts.items():
        prod.produce(config.TOPIC_DICT, key=f"v{sim.DICT_VERSION}/p{p}".encode(), value=lay.to_json().encode())
    prod.produce(config.TOPIC_DICT, key=f"v{sim.DICT_VERSION}/manifest".encode(),
                 value=str(sorted(l.layout_id for l in layouts.values())).encode())
    prod.flush(30)
    log(f"published {len(layouts)} layouts for dictionary v{sim.DICT_VERSION}")

    now_ms = lambda: int(time.time() * 1000)
    midnight = int(dt.datetime.now(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)
    last = last_scet_on_topic()
    t = max(midnight, (last + 1) if last else midnight)
    log("starting at", dt.datetime.fromtimestamp(t / 1000, dt.timezone.utc), "(catch-up burst)" if now_ms() - t > 5000 else "")
    seq, sent = 0, 0
    while True:
        end = min(now_ms() - 200, t + 600_000)          # chunks of at most 10 min while catching up
        if end <= t:
            time.sleep(0.25)
            continue
        rel = con.execute(f"""WITH x AS ({sim.raw_sql(t, end)})
                              SELECT x.packet, x.ms, x.channel_id, x.v, d.type, d.a, d.b, d.raw FROM x JOIN sim_dict d USING (channel_id)
                              ORDER BY x.packet, x.ms, x.channel_id""").fetchnumpy()
        if len(rel["ms"]):
            v, a, b, typ = rel["v"], rel["a"], rel["b"], rel["type"]
            isf = typ == "FLOAT"
            dn = np.where(isf, np.round((v - b) / a), np.round(v)).astype(np.int64)
            lo = np.where(rel["raw"] == "i4", -2**31, 0)
            hi = np.select([rel["raw"] == "u1", rel["raw"] == "u2", rel["raw"] == "u4"], [255, 65535, 2**32 - 1], 2**31 - 1)
            dn = np.clip(dn, lo, hi)
            eu = np.round(dn * a + b, 6)
            pk = rel["packet"]
            for p in np.unique(pk):
                lay = layouts[int(p)]
                sel = pk == p
                n = len(lay.channels)
                ms = rel["ms"][sel].reshape(-1, n)[:, 0]
                msgs = frames.encode_many(lay, seq, ms, dn[sel].reshape(-1, n), eu[sel].reshape(-1, n))
                key = str(int(p)).encode()
                for s, m in zip(ms, msgs):
                    while True:
                        try:
                            prod.produce(config.TOPIC_RT, key=key, value=m, timestamp=int(s) + 420)   # Kafka timestamp = ERT
                            break
                        except BufferError:                     # bounded buffer: wait (a real producer drops and counts)
                            prod.poll(0.5)
                seq += len(msgs)
                sent += len(msgs)
            prod.poll(0)
        t = end
        if now_ms() - t > 5000:
            prod.flush(30)
            log(f"catch-up: {sent} frames sent, at {dt.datetime.fromtimestamp(t / 1000, dt.timezone.utc):%H:%M:%S}")


if __name__ == "__main__":
    main()
