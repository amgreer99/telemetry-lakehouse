"""Yamcs connector (out of process, ADR 0021 FD6): only Yamcs's public HTTP/WebSocket API, LGPL yamcs-client.

    FD2 dictionary   GET /api/mdb/{instance}/space-systems/{ss}:exportXTCE, parsed here (no Yamcs code)
    FD3 realtime     WebSocket parameter subscription on the realtime processor: raw value -> dn, eng value -> eu,
                     generation time -> scet, reception time -> ert
    FD4 interval     Parameter Archive: rebuild the interval, then StreamParameterValues. The archive holds dump
                     data that the realtime processor never sees (Yamcs streams tm_realtime vs tm_dump)

Packets: a parameter belongs to the SequenceContainer that lists it; the container's APID restriction is the packet id.
"""
import datetime as dt
import threading
import time
import xml.etree.ElementTree as ET

import numpy as np
import pyarrow as pa

from .contract import Connector, NativeChannel, PacketSamples

NS = {"x": "http://www.omg.org/spec/XTCE/20180204"}
RAW = {(8, False): "u1", (16, False): "u2", (32, False): "u4", (32, True): "i4"}


def parse_xtce(xml, packet_param="ccsds_apid"):
    """[NativeChannel] from an XTCE document: calibrated floats, enumerations and integers that a container lists."""
    root = ET.fromstring(xml)
    ss = root.get("name")
    types = {}
    for t in root.find("x:TelemetryMetaData/x:ParameterTypeSet", NS):
        tag = t.tag.split("}")[1]
        enc = t.find("x:IntegerDataEncoding", NS)
        if enc is None:
            continue
        bits = int(enc.get("sizeInBits", "8"))
        signed = enc.get("encoding", "unsigned") in ("twosComplement", "signMagnitude", "onesComplement")
        u = t.find("x:UnitSet/x:Unit", NS)
        d = dict(raw=RAW.get((bits, signed)), units=(u.text or "") if u is not None else "", a=1.0, b=0.0, labels=None)
        if tag == "FloatParameterType":
            terms = {int(x.get("exponent")): float(x.get("coefficient"))
                     for x in enc.findall("x:DefaultCalibrator/x:PolynomialCalibrator/x:Term", NS)}
            d.update(type="FLOAT", a=terms.get(1, 1.0), b=terms.get(0, 0.0))
        elif tag == "EnumeratedParameterType":
            labs = {int(e.get("value")): e.get("label") for e in t.findall("x:EnumerationList/x:Enumeration", NS)}
            d.update(type="STATUS", labels=[labs[i] for i in range(max(labs) + 1)] if labs else None)
        elif tag == "IntegerParameterType":
            d.update(type="SIGNED_INT" if t.get("signed", "true") == "true" else "UNSIGNED_INT")
        else:
            continue
        types[t.get("name")] = d
    ptype = {p.get("name"): p.get("parameterTypeRef") for p in root.find("x:TelemetryMetaData/x:ParameterSet", NS)}
    out = []
    for c in root.find("x:TelemetryMetaData/x:ContainerSet", NS):
        cmp_ = c.find("x:BaseContainer/x:RestrictionCriteria/x:Comparison", NS)
        if cmp_ is None or cmp_.get("parameterRef") != packet_param:
            continue
        pk = int(cmp_.get("value"))
        for e in c.findall("x:EntryList/x:ParameterRefEntry", NS):
            n = e.get("parameterRef")
            d = types.get(ptype.get(n))
            if d is None or d["raw"] is None:
                continue
            out.append(NativeChannel(f"/{ss}/{n}", pk, d["type"], d["raw"], d["a"], d["b"], d["labels"], d["units"]))
    return out


# Yamcs Value proto (yamcs.protobuf.yamcs_pb2.Value.Type) -> field. Reading the proto directly avoids yamcs-client's
# per-value datetime parsing.
_GET = {0: "floatValue", 1: "doubleValue", 2: "uint32Value", 3: "sint32Value", 7: "uint64Value", 8: "sint64Value"}


def _val(v):
    """A Yamcs Value proto as a number; None for strings, enumerations (eng side) and anything else."""
    t = v.type
    f = _GET.get(t)
    if f is not None:
        return getattr(v, f)
    if t == 9:   # BOOLEAN
        return int(v.booleanValue)
    return None


def _ms(ts):
    return ts.seconds * 1000 + ts.nanos // 1_000_000


class YamcsConnector(Connector):
    kind = "yamcs"

    def __init__(self, address="localhost:8090", instance="testbed", space_system=None, processor="realtime"):
        from yamcs.client import YamcsClient
        self.address, self.instance, self.processor = address, instance, processor
        self.ss = space_system or instance
        self.client = YamcsClient(address)
        self._dict = None
        self.reconnects = 0
        self.ws_closed = 0
        self.deliveries = 0

    def xtce(self):
        import requests
        r = requests.get(f"http://{self.address}/api/mdb/{self.instance}/space-systems/{self.ss}:exportXTCE", timeout=60)
        r.raise_for_status()
        return r.text

    def dictionary(self):
        if self._dict is None:
            self._dict = parse_xtce(self.xtce())
            self.packet_of = {c.name: c.packet for c in self._dict}
            self.cols = {}
            for c in self._dict:
                self.cols.setdefault(c.packet, []).append(c.name)
            self.pos = {p: {n: i for i, n in enumerate(ns)} for p, ns in self.cols.items()}
        return self._dict

    def _group(self, pvs):
        """(name, ParameterValue proto) pairs -> PacketSamples per (packet, generation time)."""
        acc = {}
        for n, pv in pvs:
            p = self.packet_of.get(n)
            if p is None:
                continue
            g = _ms(pv.generationTime)
            k = (p, g)
            a = acc.get(k)
            if a is None:
                k_ = len(self.cols[p])
                a = acc[k] = [_ms(pv.acquisitionTime), np.zeros(k_, np.int64), np.full(k_, np.nan), np.zeros(k_, bool)]
            i = self.pos[p][n]
            a[1][i] = _val(pv.rawValue)
            e = _val(pv.engValue)
            if e is not None:
                a[2][i] = e
            a[3][i] = True
        out = {}
        for (p, g), (ert, dn, eu, seen) in acc.items():
            if not seen.all():
                names = tuple(n for n, s in zip(self.cols[p], seen) if s)
                dn, eu = dn[seen], eu[seen]
            else:
                names = tuple(self.cols[p])
            o = out.setdefault((p, names), [[], [], [], []])
            o[0].append(g); o[1].append(ert); o[2].append(dn); o[3].append(eu)
        return [PacketSamples(p, names, np.array(o[0], np.int64), np.array(o[1], np.int64), np.vstack(o[2]),
                              np.vstack(o[3])) for (p, names), o in out.items()]

    def realtime(self, sink, stop):
        """Subscribe to every dictionary parameter; on a closed WebSocket (Yamcs closes slow clients), resubscribe
        and count it: whatever arrived meanwhile is a gap only FD4 can fill."""
        names = [c.name for c in self.dictionary()]
        proc = self.client.get_processor(self.instance, self.processor)

        def on_data(pdata):
            self.deliveries += 1
            m = pdata._mapping                  # subscription updates carry numeric ids, mapped once per subscription
            for s in self._group((m[pv.numericId].name, pv) for pv in pdata._proto.values):
                sink(s)
        while not stop.is_set():
            sub = proc.create_parameter_subscription(names, on_data=on_data, send_from_cache=False)
            while not stop.is_set() and not sub.done():
                time.sleep(0.2)
            if not stop.is_set():
                self.ws_closed += 1
                self.reconnects += 1
            try:
                sub.cancel()
            except Exception:
                pass

    def rebuild(self, t0_ms, t1_ms, settle_s=3, timeout_s=600):
        """Ask the Parameter Archive to rebuild [t0, t1) from the packet archive (realtime and dump), then wait
        until a probe count stops changing."""
        arc = self.client.get_archive(self.instance)
        t0 = dt.datetime.fromtimestamp(t0_ms / 1000, dt.timezone.utc)
        t1 = dt.datetime.fromtimestamp(t1_ms / 1000, dt.timezone.utc)
        arc.rebuild_parameter_archive(t0, t1)
        probe = self.dictionary()[0].name
        last, t_start = -1, time.time()
        while time.time() - t_start < timeout_s:
            time.sleep(settle_s)
            n = sum(len(pd.parameters) for pd in arc.stream_parameter_values(probe, t0, t1))
            if n == last and n > 0:
                return n
            last = n
        raise TimeoutError("parameter archive rebuild did not settle")

    def interval(self, t0_ms, t1_ms, rebuild=True, chunk_ms=3_600_000):
        """FD4: every sample in the Parameter Archive for [t0, t1), one table per hour of scet."""
        if rebuild:
            self.rebuild(t0_ms, t1_ms)
        names = [c.name for c in self.dictionary()]
        arc = self.client.get_archive(self.instance)
        for a in range(t0_ms, t1_ms, chunk_ms):
            b = min(a + chunk_ms, t1_ms)
            ch, sc, er, dn, eu = [], [], [], [], []
            for pdata in arc.stream_parameter_values(names, dt.datetime.fromtimestamp(a / 1000, dt.timezone.utc),
                                                     dt.datetime.fromtimestamp(b / 1000, dt.timezone.utc)):
                for pv in pdata._proto.parameter:
                    n = pv.id.name                  # the archive answers with the short name; the realtime
                    ch.append(n if n.startswith("/") else f"/{self.ss}/{n}")   # subscription with the qualified one
                    sc.append(_ms(pv.generationTime))
                    er.append(_ms(pv.acquisitionTime))
                    dn.append(_val(pv.rawValue))
                    e = _val(pv.engValue)
                    eu.append(np.nan if e is None else e)
            yield pa.table({"channel": pa.array(ch, pa.string()), "scet_ms": pa.array(sc, pa.int64()),
                            "ert_ms": pa.array(er, pa.int64()), "dn": pa.array(dn, pa.int64()),
                            "eu": pa.array(np.array(eu, np.float64), pa.float64(), from_pandas=True)})

    def health(self):
        return dict(yamcs_ws_closed=self.ws_closed, yamcs_reconnects=self.reconnects, yamcs_deliveries=self.deliveries)
