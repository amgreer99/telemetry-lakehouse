"""The testbed's synthetic spacecraft as a front door: the control for D4. SYNTHETIC DATA ONLY.

There is no front door in the way: the testbed's own delivery (with any fault profile, at any pace) is handed to the
emitter in process. Anything a real connector adds (latency, losses, rate limits) shows up against this one.
Needs lakehouse-testbed installed."""
import numpy as np
import pyarrow as pa

from .contract import Connector, NativeChannel, PacketSamples


class SyntheticConnector(Connector):
    kind = "synthetic"

    def __init__(self, data_dir, profile="clean", pace="asap", t0_ms=None, t1_ms=None, send_log=None):
        from lakehouse_testbed.generate import load_manifest
        from lakehouse_testbed.model import Spacecraft
        from lakehouse_testbed.scale import Scale
        m = load_manifest(data_dir)
        self.sc = Spacecraft(Scale(**m["scale"]))
        self.profile, self.pace, self.t0, self.t1 = profile, pace, t0_ms, t1_ms
        self.send_log = send_log
        self.names = {c.channel_id: c.name for c in self.sc.channels}

    def dictionary(self):
        from lakehouse_testbed.generate import dictionary
        rows = [r for r in dictionary(self.sc).to_pylist() if r["dict_version"] == 1]
        return [NativeChannel(r["name"], int(r["packet"]), r["type"], r["raw"], r["a"], r["b"], r["labels"],
                              r["units"] or "") for r in rows]

    def _samples(self, f):
        return PacketSamples(int(f.packet), tuple(self.names[int(c)] for c in f.cids), f.scet, f.ert, f.dn, f.eu)

    def realtime(self, sink, stop):
        from lakehouse_testbed import feed, stream
        pacer = feed.Pacer(self.pace, points_per_second=len(self.names))
        rows = 0
        for ch in stream.deliveries(self.sc, self.profile, self.t0, self.t1, step_ms=pacer.step_ms()):
            if stop.is_set():
                break
            pacer.wait(ch, rows)
            for f in ch.groups:
                if len(f):
                    sink(self._samples(f))
            rows += ch.n_rows

    def interval(self, t0_ms, t1_ms):
        from lakehouse_testbed.generate import rows
        t = rows(self.sc, t0_ms, t1_ms, order="channel")
        cid = t.column("channel_id").to_numpy()
        yield pa.table({"channel": pa.array([self.names[int(c)] for c in cid], pa.string()),
                        "scet_ms": t.column("scet").cast(pa.int64()), "ert_ms": t.column("ert").cast(pa.int64()),
                        "dn": t.column("dn"), "eu": t.column("eu")})
