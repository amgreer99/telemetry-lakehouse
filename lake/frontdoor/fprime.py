"""F Prime GDS connector (fprime-gds 4.x, Apache-2.0).

    FD2 dictionary   the deployment's F Prime JSON dictionary (telemetryChannels, enum typeDefinitions,
                     telemetryPacketSets) plus a calibration sidecar: F Prime channels carry one value and the GDS
                     has no calibration, so a FLOAT channel's (a, b) cannot come from the front door
    FD3 realtime     a DataHandlerPlugin. The GDS starts it in its own data-handlers process and hands it every
                     decoded telemetry packet (FW_PACKET_PACKETIZED_TLM); it calls the shared Emitter
    FD4 interval     the GDS's raw log recv.bin, deframed and decoded by the GDS's own classes, filtered by scet

Plugin setup: `pip install -e lake/frontdoor/fprime_plugin` registers the entry point; configure it with
FRONTDOOR_SOURCE, FRONTDOOR_REGISTRY, FRONTDOOR_FPRIME_DICTIONARY, FRONTDOOR_FPRIME_CALIBRATION, KAFKA,
FRONTDOOR_METRICS_PORT, FRONTDOOR_EMIT_LOG, FRONTDOOR_STATS. Without FRONTDOOR_SOURCE the plugin does nothing.
"""
import atexit
import json
import os
import time

import numpy as np
import pyarrow as pa

from .contract import Connector, NativeChannel, PacketSamples

RAW = {"U8": "u1", "U16": "u2", "U32": "u4", "I32": "i4"}


class FprimeConnector(Connector):
    kind = "fprime"

    def __init__(self, dictionary_json, calibration_json=None, recv_bin=None, packet_set=None):
        with open(dictionary_json) as f:
            self.d = json.load(f)
        self.dict_path = dictionary_json
        self.cal = {}
        if calibration_json:
            with open(calibration_json) as f:
                self.cal = json.load(f)
        self.recv_bin = recv_bin
        sets = self.d.get("telemetryPacketSets") or []
        self.pset = next((s for s in sets if s["name"] == packet_set), sets[0] if sets else None)
        self._dict = None

    def dictionary(self):
        if self._dict is not None:
            return self._dict
        enums = {t["qualifiedName"]: t for t in self.d.get("typeDefinitions", []) if t.get("kind") == "enum"}
        packet_of = {}
        for p in (self.pset or {}).get("members", []):
            for n in p["members"]:
                packet_of[n] = int(p["id"])
        out = []
        for ch in self.d["telemetryChannels"]:
            n, t = ch["name"], ch["type"]
            if n not in packet_of:
                continue                     # not in a downlinked packet: nothing will arrive for it
            cal = self.cal.get(n, {})
            if t["name"] in enums:
                e = enums[t["name"]]
                consts = {c["value"]: c["name"] for c in e["enumeratedConstants"]}
                raw = RAW.get(e["representationType"]["name"])
                labels = [consts.get(i) for i in range(max(consts) + 1)] if consts else None
                out.append(NativeChannel(n, packet_of[n], "STATUS", raw, 1.0, 0.0, labels, cal.get("units", "")))
                continue
            raw = RAW.get(t["name"])
            if raw is None:
                continue                     # F32/F64/strings: not a dn the 0008 layout can carry
            if cal.get("type") == "FLOAT":
                out.append(NativeChannel(n, packet_of[n], "FLOAT", raw, cal["a"], cal["b"], None, cal.get("units", "")))
            else:
                out.append(NativeChannel(n, packet_of[n], "SIGNED_INT" if raw == "i4" else "UNSIGNED_INT", raw,
                                         units=cal.get("units", "")))
        self._dict = out
        self.by_name = {c.name: c for c in out}
        self.a = {c.name: c.a for c in out}
        self.b = {c.name: c.b for c in out}
        return out

    def _cols(self, names):
        """Per-column (is_float, a, b, is_status, label->index) for a packet's channel names, cached."""
        key = names
        c = self._colcache.get(key) if hasattr(self, "_colcache") else None
        if c is None:
            if not hasattr(self, "_colcache"):
                self._colcache = {}
            chs = [self.by_name.get(n) for n in names]
            isf = np.array([x is not None and x.type == "FLOAT" for x in chs])
            a = np.array([x.a if x is not None else 1.0 for x in chs])
            b = np.array([x.b if x is not None else 0.0 for x in chs])
            iss = np.array([x is not None and x.type == "STATUS" for x in chs])
            lab = [({l: i for i, l in enumerate(x.labels)} if x is not None and x.labels else None) for x in chs]
            c = self._colcache[key] = (isf, a, b, iss, lab)
        return c

    def samples(self, packet, chdata_lists, ert_ms):
        """[[ChData] per packet sample] of one packet -> PacketSamples. eu = a * dn + b for FLOAT: the calibration
        is applied here, in the connector, because F Prime does not carry it."""
        self.dictionary()
        names = tuple(cd.template.get_full_name() for cd in chdata_lists[0])
        isf, a, b, iss, lab = self._cols(names)
        n, k = len(chdata_lists), len(names)
        dn = np.empty((n, k), np.int64)
        scet = np.empty(n, np.int64)
        for i, lst in enumerate(chdata_lists):
            t = lst[0].time
            scet[i] = t.seconds * 1000 + t.useconds // 1000
            for j, cd in enumerate(lst):
                v = cd.val_obj.val
                dn[i, j] = lab[j][v] if lab[j] is not None else v
        eu = dn.astype(np.float64)
        eu[:, isf] = dn[:, isf] * a[isf] + b[isf]
        eu[:, iss] = np.nan
        return PacketSamples(packet, names, scet, np.full(n, ert_ms, np.int64), dn, eu)

    # ---------------------------------------------------------------------------------------------- FD4
    def _decoders(self):
        from fprime_gds.common.loaders.ch_json_loader import ChJsonLoader
        from fprime_gds.common.loaders.pkt_json_loader import PktJsonLoader
        from fprime_gds.common.decoders.pkt_decoder import PktDecoder
        ch = ChJsonLoader(self.dict_path)
        ch_id = ch.get_id_dict(self.dict_path)
        ch_name = ch.get_name_dict(self.dict_path)
        pk = PktJsonLoader(self.dict_path)
        pk_name = pk.get_id_dict(self.dict_path, self.pset["name"], ch_name)
        return PktDecoder(pk_name, ch_id)

    def _decode_recv_bin(self):
        """Every packet in recv.bin, decoded by the GDS's own classes, first copy of each (packet, scet) kept. recv.bin is what the
        GDS's DataLogger writes (in the UI process, so only with the GUI on): every message it received from the
        comm process, as [U32 length][U16 descriptor][body]."""
        from fprime_gds.common.distributor.distributor import Distributor
        self.dictionary()
        dec = self._decoders()
        dist = Distributor()
        with open(self.recv_bin, "rb") as f:
            data = bytearray(f.read())
        _, msgs = dist.parse_into_raw_msgs_api(data)
        ch, sc, er, dn, eu = [], [], [], [], []
        seen, dups = set(), 0
        for raw in msgs:
            _, desc, body = dist.parse_raw_msg_api(raw)
            if desc != 4:                                   # FW_PACKET_PACKETIZED_TLM
                continue
            lst = dec.decode_api(body)
            if not lst:
                continue
            t = lst[0].time
            s = t.seconds * 1000 + t.useconds // 1000
            pid = int.from_bytes(body[:2], "big")
            if (pid, s) in seen:              # F Prime has no ground dedup: a re-downlinked packet is a second copy
                dups += 1
                continue
            seen.add((pid, s))
            smp = self.samples(pid, [lst], 0)
            k = len(smp.names)
            ch.extend(smp.names); sc.extend([s] * k); er.extend([s] * k)
            dn.extend(smp.dn[0].tolist()); eu.extend(smp.eu[0].tolist())
        self.duplicates_dropped = dups
        self._decoded = pa.table({"channel": pa.array(ch, pa.string()), "scet_ms": pa.array(sc, pa.int64()),
                                  "ert_ms": pa.array(er, pa.int64()), "dn": pa.array(dn, pa.int64()),
                                  "eu": pa.array(np.array(eu, np.float64), pa.float64(), from_pandas=True)})

    def interval(self, t0_ms, t1_ms):
        """FD4 for [t0, t1): recv.bin is decoded once (all of it), then filtered by scet."""
        if getattr(self, "_decoded", None) is None:
            self._decode_recv_bin()
        s = self._decoded.column("scet_ms").to_numpy()
        yield self._decoded.filter(pa.array((s >= t0_ms) & (s < t1_ms)))


# ---------------------------------------------------------------------------------------------- the GDS plugin
try:
    from fprime_gds.common.handlers import DataHandlerPlugin
    from fprime_gds.plugin.definitions import gds_plugin

    @gds_plugin(DataHandlerPlugin)
    class LakeFrontDoor(DataHandlerPlugin):
        """Runs in the GDS's custom data-handlers process: decoded packets -> the shared Emitter (ADR 0021 FD3)."""

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.em = None
            src = os.environ.get("FRONTDOOR_SOURCE")
            if not src:
                return
            from .contract import Registry
            from .emitter import Emitter
            self.con = FprimeConnector(os.environ["FRONTDOOR_FPRIME_DICTIONARY"],
                                       os.environ.get("FRONTDOOR_FPRIME_CALIBRATION"))
            self.em = Emitter(src, Registry.load(os.environ["FRONTDOOR_REGISTRY"]), kafka=os.environ.get("KAFKA"),
                              emit_log=os.environ.get("FRONTDOOR_EMIT_LOG"))
            self.em.publish_dictionary(self.con.dictionary())
            if os.environ.get("FRONTDOOR_METRICS_PORT"):
                self.em.serve_metrics(int(os.environ["FRONTDOOR_METRICS_PORT"]))
            self.first = None
            self.pending, self.last_flush = {}, time.time()
            self.building, self.incomplete = {}, 0
            self.size = {}
            for c in self.con.dictionary():
                self.size[c.packet] = self.size.get(c.packet, 0) + 1
            import threading
            self.lock = threading.Lock()
            threading.Thread(target=self._timer, daemon=True).start()     # flush every 50 ms, also after the last packet
            atexit.register(self._close)

        def _timer(self):
            while True:
                time.sleep(0.05)
                self._flush(time.time())

        @classmethod
        def get_name(cls):
            return "lake-front-door"

        def get_handled_descriptors(self):
            return ["FW_PACKET_PACKETIZED_TLM"]

        def data_callback(self, data, sender=None):
            if self.em is None or not data:
                return
            if self.first is None:
                self.first = time.time()
            # The GDS hands packet telemetry over one ChData at a time (the packet's channels in order, same time
            # tag). Rebuild each packet sample, then group whole samples per packet for up to 50 ms.
            n = data.template.get_full_name()
            ch = self.con.by_name.get(n)
            if ch is None:
                return
            t = data.time
            key = (ch.packet, t.seconds, t.useconds)
            with self.lock:
                cur = self.building.get(ch.packet)
                if cur is not None and cur[0] != key:
                    self.incomplete += 1                    # a packet sample cut short: never guess
                    cur = None
                if cur is None:
                    cur = self.building[ch.packet] = (key, [])
                cur[1].append(data)
                if len(cur[1]) == self.size[ch.packet]:
                    names = tuple(c.template.get_full_name() for c in cur[1])
                    self.pending.setdefault(names, []).append(cur[1])
                    del self.building[ch.packet]

        def _flush(self, now):
            ert = int(now * 1000)
            with self.lock:
                pending, self.pending = self.pending, {}
            if not pending:
                return
            for names, lists in pending.items():
                pk = self.con.by_name[names[0]].packet if names[0] in getattr(self.con, "by_name", {}) else None
                if pk is None:
                    continue
                self.em.emit(self.con.samples(pk, lists, ert))
            self.last_flush = now
            st = os.environ.get("FRONTDOOR_STATS")
            if st:
                import resource
                ru = resource.getrusage(resource.RUSAGE_SELF)
                with open(st + ".tmp", "w") as f:
                    json.dump(dict(source=self.em.source, **self.em.c, first_sample_unix=self.first,
                                   fprime_incomplete_packets=self.incomplete,
                                   cpu_s=round(ru.ru_utime + ru.ru_stime, 2), peak_rss_mb=round(ru.ru_maxrss / 1024, 1)), f)
                os.replace(st + ".tmp", st)

        def _close(self):
            if self.em is not None:
                self._flush(time.time())
                self.em.close()
except ImportError:          # fprime-gds not installed: the connector still works for dictionaries and recv.bin
    pass
