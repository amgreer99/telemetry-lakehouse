"""Typed binary frames with layout ids (D8).

Kafka key = packet id, Kafka timestamp = ERT (ms), value = 19-byte header + payload:
  u8 format (0x56) | u16 dict_version | u32 layout_id | u32 seq | i64 scet_ms | values in layout order, each at its
  declared raw width, then a float64 engineering value for every FLOAT channel (the unpacker's calibration).
tlm.dict (compacted) holds one JSON record per (dict_version, packet), key "v<N>/p<packet>", published before any
frame uses it. A consumer that meets an unknown layout id parks the frame and waits for the dictionary.
"""
import hashlib, json, struct
import numpy as np

HDR = struct.Struct("<BHIIq")
FORMAT_TYPED = 0x56


class Layout:
    def __init__(self, packet, channels, dict_version):
        """channels: list of dicts with channel_id, type, raw, a, b, labels (ordered as on the wire)."""
        self.packet, self.channels, self.dict_version = packet, channels, dict_version
        desc = json.dumps([packet] + [[c["channel_id"], c["raw"], c["type"], round(c["a"], 12), round(c["b"], 12), c.get("labels")]
                                      for c in channels]).encode()
        self.layout_id = int.from_bytes(hashlib.sha256(desc).digest()[:4], "little")
        self.cids = np.array([c["channel_id"] for c in channels], dtype=np.int32)
        self.is_float = np.array([c["type"] == "FLOAT" for c in channels])
        self.is_enum = np.array([c["type"] == "STATUS" for c in channels])
        f = [(f"c{c['channel_id']}", "<" + c["raw"]) for c in channels] + \
            [(f"e{c['channel_id']}", "<f8") for c in channels if c["type"] == "FLOAT"]
        self.dtype = np.dtype(f)

    def to_json(self):
        return json.dumps({"dict_version": self.dict_version, "layout_id": self.layout_id, "packet": self.packet,
                           "channels": self.channels})

    @classmethod
    def from_json(cls, s):
        o = json.loads(s)
        lay = cls(o["packet"], o["channels"], o["dict_version"])
        assert lay.layout_id == o["layout_id"], "layout id mismatch: dictionary record corrupt"
        return lay

    def encode(self, seq, scet_ms, dn, eu):
        """dn: int64[n] in layout order; eu: float64[n] (only FLOAT positions are used)."""
        rec = np.zeros(1, self.dtype)
        n = len(self.channels)
        for k in range(n):
            rec[0][k] = dn[k]
        j = n
        for k in np.flatnonzero(self.is_float):
            rec[0][j] = eu[k]; j += 1
        return HDR.pack(FORMAT_TYPED, self.dict_version, self.layout_id, seq, scet_ms) + rec.tobytes()


def header(buf):
    return HDR.unpack_from(buf)      # (format, dict_version, layout_id, seq, scet_ms)


def decode(buf, layouts):
    """Return (layout, scet_ms, dn int64[n], eu float64[n] (NaN where not FLOAT)) or None if the layout is unknown."""
    fmt, dv, lid, seq, scet = HDR.unpack_from(buf)
    lay = layouts.get(lid)
    if lay is None:
        return None
    row = np.frombuffer(buf, lay.dtype, count=1, offset=HDR.size)[0].tolist()
    n = len(lay.channels)
    dn = np.array(row[:n], dtype=np.int64)
    eu = np.full(n, np.nan)
    eu[lay.is_float] = row[n:]
    return lay, scet, dn, eu


def layouts_from_dictionary(rows, dict_version):
    """rows: dictionary rows (dicts). Returns {packet: Layout}."""
    by_p = {}
    for r in sorted(rows, key=lambda r: r["channel_id"]):
        by_p.setdefault(r["packet"], []).append({k: r[k] for k in ("channel_id", "name", "type", "raw", "a", "b", "labels", "units")})
    return {p: Layout(p, chs, dict_version) for p, chs in by_p.items()}


def encode_many(lay, seq0, scets, dn, eu):
    """Vectorised encode of many samples of one packet. dn, eu: [n_samples, n_channels] in layout order."""
    rec = np.zeros(len(scets), lay.dtype)
    for k, c in enumerate(lay.channels):
        rec[f"c{c['channel_id']}"] = dn[:, k]
        if c["type"] == "FLOAT":
            rec[f"e{c['channel_id']}"] = eu[:, k]
    body = rec.tobytes()
    sz = lay.dtype.itemsize
    return [HDR.pack(FORMAT_TYPED, lay.dict_version, lay.layout_id, (seq0 + i) & 0xFFFFFFFF, int(s)) + body[i * sz:(i + 1) * sz]
            for i, s in enumerate(scets)]
