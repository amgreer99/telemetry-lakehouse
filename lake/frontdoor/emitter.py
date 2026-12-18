"""The half of every connector that does not depend on the front door (ADR 0021 FD1, FD2 output, FD3 output, FD4, FD5).

    em = Emitter(source="yamcs", registry=Registry.load(...), landing="/landing")
    em.publish_dictionary(connector.dictionary())     # 0008 layouts on tlm.<source>.dict, before any frame
    em.emit(packet_samples)                           # 0008 typed frames on tlm.<source>.rt
    em.write_interval(t0_ms, t1_ms, tables)           # FD4 Parquet + manifest in <landing>/<source>/
    em.serve_metrics(9464)                            # FD5 counters, OpenMetrics text on /metrics

Frames are byte-for-byte what the C2 producer writes (lakecore.frames), so lakectl ingest and the live edge read a
front door's topic without knowing which front door it is.
"""
import hashlib
import json
import os
import threading
import time

import numpy as np

from lakecore import config, frames

FD4_COLUMNS = ("channel", "scet", "ert", "dn", "eu", "status", "alarm", "dict_version")


class Emitter:
    def __init__(self, source, registry, kafka=None, landing=None, dict_version=1, emit_log=None, create_topics=True,
                 producer_config=None):
        self.source, self.reg, self.dict_version = source, registry, dict_version
        self.kafka = kafka or config.KAFKA
        self.rt, self.dt = f"tlm.{source}.rt", f"tlm.{source}.dict"     # FD1
        self.landing = landing
        self.emit_log = emit_log
        self._log = []
        self.c = dict(samples_in=0, frames_out=0, rows_out=0, bytes_out=0, batch_files_out=0, batch_rows_out=0,
                      layouts_published=0, unmapped_parameters=0, incomplete_samples=0, last_scet_ms=0,
                      last_emit_unix=0.0, last_interval_end_ms=0)
        self.layouts, self.perm, self.native = {}, {}, {}
        self.seq = 0
        self.lock = threading.Lock()
        self.prod = None
        self.create_topics = create_topics
        self.pcfg = {"bootstrap.servers": self.kafka, "linger.ms": 5, "compression.type": "zstd", "acks": "all",
                     "enable.idempotence": True, "queue.buffering.max.messages": 2_000_000,
                     "queue.buffering.max.kbytes": 1_048_576, **(producer_config or {})}

    # -------------------------------------------------------------------------------------------- Kafka
    def _producer(self):
        if self.prod is None:
            from confluent_kafka import Producer
            if self.create_topics:
                self._ensure_topics()
            self.prod = Producer(self.pcfg)
        return self.prod

    def _ensure_topics(self):
        from confluent_kafka.admin import AdminClient, NewTopic
        a = AdminClient({"bootstrap.servers": self.kafka})
        have = set(a.list_topics(timeout=10).topics)
        want = [NewTopic(self.rt, 1, 1, config={"retention.ms": str(3 * 86_400_000)}),
                NewTopic(self.dt, 1, 1, config={"cleanup.policy": "compact"})]
        new = [t for t in want if t.topic not in have]
        if new:
            for _, f in a.create_topics(new).items():
                try:
                    f.result(30)
                except Exception as e:
                    if "TOPIC_ALREADY_EXISTS" not in str(e):
                        raise

    # -------------------------------------------------------------------------------------------- FD2
    def layouts_for(self, channels):
        """{packet: Layout} for the native channels the registry maps. Unmapped channels are counted, not sent."""
        by_p = {}
        unmapped = []
        for ch in channels:
            ch.check()
            self.native[ch.name] = ch
            cid = self.reg.map.get(ch.name)
            if cid is None:
                unmapped.append(ch.name)
                continue
            by_p.setdefault(ch.packet, []).append(
                {"channel_id": cid, "name": ch.name, "type": ch.type, "raw": ch.raw, "a": float(ch.a),
                 "b": float(ch.b), "labels": list(ch.labels) if ch.labels else None, "units": ch.units or ""})
        self.c["unmapped_parameters"] = len(unmapped)
        self.unmapped = unmapped
        return {p: frames.Layout(p, sorted(chs, key=lambda c: c["channel_id"]), self.dict_version)
                for p, chs in by_p.items()}

    def publish_dictionary(self, channels):
        """Layouts to tlm.<source>.dict, flushed, before the first frame that uses them; never deleted."""
        self.layouts = self.layouts_for(channels)
        p = self._producer()
        for pk, lay in sorted(self.layouts.items()):
            p.produce(self.dt, key=f"v{self.dict_version}/p{pk}".encode(), value=lay.to_json().encode())
        p.produce(self.dt, key=f"v{self.dict_version}/manifest".encode(),
                  value=str(sorted(l.layout_id for l in self.layouts.values())).encode())
        left = p.flush(30)
        if left:
            raise RuntimeError(f"{left} dictionary records not delivered to {self.dt}")
        self.c["layouts_published"] = len(self.layouts)
        return self.layouts

    def _perm(self, packet, names):
        """Column positions in a PacketSamples -> layout order; None if a layout channel is missing."""
        key = (packet, names)
        if key not in self.perm:
            lay = self.layouts.get(packet)
            if lay is None:
                self.perm[key] = None
            else:
                pos = {n: i for i, n in enumerate(names)}
                idx = [pos.get(c["name"]) for c in lay.channels]
                self.perm[key] = None if any(i is None for i in idx) else np.array(idx)
        return self.perm[key]

    # -------------------------------------------------------------------------------------------- FD3
    def emit(self, s):
        """Typed frames for n samples of one packet: key = packet, Kafka timestamp = ert, seq per source."""
        n = len(s.scet_ms)
        with self.lock:
            self.c["samples_in"] += n * len(s.names)
            idx = self._perm(s.packet, s.names)
            if idx is None:
                self.c["incomplete_samples"] += n
                return
            lay = self.layouts[s.packet]
            msgs = frames.encode_many(lay, self.seq, s.scet_ms, s.dn[:, idx], s.eu[:, idx])
            self.seq += n
            p = self._producer()
            key = str(s.packet).encode()
            for m, ert in zip(msgs, s.ert_ms.tolist()):
                while True:
                    try:
                        p.produce(self.rt, key=key, value=m, timestamp=int(ert))
                        break
                    except BufferError:
                        p.poll(0.05)
                self.c["bytes_out"] += len(m)
            p.poll(0)
            self.c["frames_out"] += n
            self.c["rows_out"] += n * len(idx)
            self.c["last_scet_ms"] = max(self.c["last_scet_ms"], int(s.scet_ms.max()))
            now = time.time()
            self.c["last_emit_unix"] = now
            if self.emit_log is not None:
                self._log.append((np.full(n, s.packet, np.int16), np.asarray(s.scet_ms, np.int64), np.full(n, now)))

    def flush(self, timeout=120):
        if self.prod is not None:
            return self.prod.flush(timeout)
        return 0

    # -------------------------------------------------------------------------------------------- FD4
    def write_interval(self, t0_ms, t1_ms, tables, fmt="parquet"):
        """One batch file for a closed interval [t0_ms, t1_ms) in the FD4 narrow schema, plus <file>.json with
        source, interval, rows and sha256. Status labels come from the native dictionary; alarm is 0 here (the lake
        derives alarms from its own limits)."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        if not self.landing:
            raise ValueError("no landing directory")
        d = os.path.join(self.landing, self.source)
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"{self.source}-{t0_ms}-{t1_ms}.{fmt}")
        tmp = path + ".part"
        schema = pa.schema([("channel", pa.string()), ("scet", pa.timestamp("ms", tz="UTC")),
                            ("ert", pa.timestamp("ms", tz="UTC")), ("dn", pa.int64()), ("eu", pa.float64()),
                            ("status", pa.string()), ("alarm", pa.int8()), ("dict_version", pa.int16())])
        rows, lo, hi = 0, None, None
        w = pq.ParquetWriter(tmp, schema, compression="zstd")
        for t in tables:
            if not t.num_rows:
                continue
            ch = t.column("channel").to_pylist()
            dn = t.column("dn").to_numpy()
            status = [None] * len(ch)
            for i, (n, v) in enumerate(zip(ch, dn.tolist())):
                nc = self.native.get(n)
                if nc is not None and nc.type == "STATUS" and nc.labels and 0 <= v < len(nc.labels):
                    status[i] = nc.labels[v]
            eu = t.column("eu").to_numpy(zero_copy_only=False)
            out = pa.table([pa.array(ch, pa.string()), pa.array(t.column("scet_ms").to_numpy(), pa.timestamp("ms", tz="UTC")),
                            pa.array(t.column("ert_ms").to_numpy(), pa.timestamp("ms", tz="UTC")), pa.array(dn, pa.int64()),
                            pa.array(eu, pa.float64(), from_pandas=True), pa.array(status, pa.string()),
                            pa.array(np.zeros(len(ch), np.int8)), pa.array(np.full(len(ch), self.dict_version, np.int16))],
                           schema=schema)
            w.write_table(out)
            rows += out.num_rows
            s = t.column("scet_ms").to_numpy()
            lo = int(s.min()) if lo is None else min(lo, int(s.min()))
            hi = int(s.max()) if hi is None else max(hi, int(s.max()))
        w.close()
        os.replace(tmp, path)
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        man = dict(source=self.source, kind="interval", t0_ms=int(t0_ms), t1_ms=int(t1_ms), rows=rows,
                   path=os.path.basename(path), format=fmt, sha256=h.hexdigest(), schema="fd4",
                   scet_min_ms=lo, scet_max_ms=hi, closes_interval=True, dict_version=self.dict_version,
                   synthetic=True, written_at=time.time())
        with open(path + ".json", "w") as f:
            json.dump(man, f, indent=2)
        with self.lock:
            self.c["batch_files_out"] += 1
            self.c["batch_rows_out"] += rows
            self.c["last_interval_end_ms"] = max(self.c["last_interval_end_ms"], int(t1_ms))
        return path, man

    # -------------------------------------------------------------------------------------------- FD5
    def metrics_text(self, extra=None):
        now = time.time()
        c = dict(self.c)
        lines = []
        def m(name, kind, help_, v):
            lines.append(f"# HELP frontdoor_{name} {help_}")
            lines.append(f"# TYPE frontdoor_{name} {kind}")
            lines.append(f'frontdoor_{name}{{source="{self.source}"}} {v}')
        m("samples_in_total", "counter", "Decoded channel samples received from the front door", c["samples_in"])
        m("frames_out_total", "counter", "Typed frames produced to tlm.<source>.rt", c["frames_out"])
        m("rows_out_total", "counter", "Channel values carried by those frames", c["rows_out"])
        m("batch_files_out_total", "counter", "FD4 batch files written to the landing directory", c["batch_files_out"])
        m("layouts_published", "gauge", "ADR 0008 layouts on tlm.<source>.dict", c["layouts_published"])
        m("unmapped_parameters", "gauge", "Native channels the registry does not map (not sent)", c["unmapped_parameters"])
        m("incomplete_samples_total", "counter", "Packet samples dropped because a layout channel was missing", c["incomplete_samples"])
        m("last_scet_ms", "gauge", "Newest scet sent", c["last_scet_ms"])
        m("lag_seconds", "gauge", "Seconds since the last frame was sent", round(now - c["last_emit_unix"], 3) if c["last_emit_unix"] else -1)
        m("last_interval_end_ms", "gauge", "End of the newest interval delivered as a batch file", c["last_interval_end_ms"])
        for k, v in (extra or {}).items():
            m(k, "gauge", "front-door specific", v)
        return "\n".join(lines) + "\n# EOF\n"

    def serve_metrics(self, port, extra=lambda: {}):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        em = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                body = em.metrics_text(extra()).encode()
                self.send_response(200 if self.path.startswith("/metrics") else 404)
                self.send_header("Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass
        srv = ThreadingHTTPServer(("127.0.0.1", port), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        return srv

    def close(self):
        left = self.flush()
        if self.emit_log and self._log:
            np.savez(self.emit_log, packet=np.concatenate([a for a, _, _ in self._log]),
                     scet=np.concatenate([b for _, b, _ in self._log]), t=np.concatenate([c for _, _, c in self._log]))
        return left
