"""The connector contract: what every front door's connector supplies to the shared emitter (ADR 0021)."""
import abc
import dataclasses
import json
from typing import Callable, Iterator, Optional

import numpy as np

TYPES = ("FLOAT", "STATUS", "UNSIGNED_INT", "SIGNED_INT")
RAWS = ("u1", "u2", "u4", "i4")


@dataclasses.dataclass
class NativeChannel:
    """One channel as the front door's own dictionary describes it (FD2 input)."""
    name: str                      # the native name, kept as the channel's name in the lake
    packet: int                    # the native packet / container / TlmPacketizer packet it arrives in
    type: str                      # FLOAT (calibrated), STATUS (enumerated), UNSIGNED_INT, SIGNED_INT
    raw: str                       # raw width of the dn: u1, u2, u4, i4
    a: float = 1.0                 # eu = a * dn + b for FLOAT
    b: float = 0.0
    labels: Optional[list] = None  # STATUS labels by dn
    units: str = ""

    def check(self):
        if self.type not in TYPES or self.raw not in RAWS:
            raise ValueError(f"{self.name}: type {self.type} raw {self.raw} not expressible in an ADR 0008 layout")


@dataclasses.dataclass
class PacketSamples:
    """n samples of one native packet, decoded by the front door (FD3 input). names: native names in column order.
    dn int64[n, k]; eu float64[n, k] (NaN where the front door gives no engineering value)."""
    packet: int
    names: tuple
    scet_ms: np.ndarray
    ert_ms: np.ndarray
    dn: np.ndarray
    eu: np.ndarray


class Registry:
    """Native channel name -> lake channel_id for one source (ADR 0021: 'the lake gains a channel registry').
    Built by matching native names to the lake dictionary's names; anything unmatched is reported, never guessed."""

    def __init__(self, source, mapping):
        self.source, self.map = source, dict(mapping)

    @staticmethod
    def normalise(native):
        """The lake name a native name most likely means: drop the front door's namespace (/space/system/ or
        component.), and F Prime's '_' for the '-' identifiers cannot hold is tried as a second form."""
        n = native.rsplit("/", 1)[-1].rsplit(".", 1)[-1]
        return [n, n.replace("_", "-")]

    @classmethod
    def match(cls, source, native_names, lake_rows):
        by_name = {r["name"]: int(r["channel_id"]) for r in lake_rows}
        m, unmatched = {}, []
        for n in native_names:
            for cand in cls.normalise(n):
                if cand in by_name:
                    m[n] = by_name[cand]
                    break
            else:
                unmatched.append(n)
        reg = cls(source, m)
        reg.unmatched = unmatched
        return reg

    def save(self, path):
        with open(path, "w") as f:
            json.dump({"source": self.source, "channels": self.map}, f, indent=1, sort_keys=True)

    @classmethod
    def load(cls, path):
        with open(path) as f:
            o = json.load(f)
        return cls(o["source"], o["channels"])


class Connector(abc.ABC):
    """One front door. A connector translates; the Emitter does everything the lake needs (FD1, FD3-FD5)."""
    kind = "abstract"

    @abc.abstractmethod
    def dictionary(self) -> list:
        """[NativeChannel] from the front door's own dictionary export (FD2)."""

    def realtime(self, sink: Callable[[PacketSamples], None], stop) -> None:
        """Pull mode: deliver decoded samples to sink until stop.is_set() (FD3). A front door that pushes into a
        plugin instead (F Prime GDS) calls the connector from its own process; see fprime.py."""
        raise NotImplementedError(f"{self.kind} pushes realtime data through its plugin")

    @abc.abstractmethod
    def interval(self, t0_ms, t1_ms) -> Iterator:
        """Narrow pyarrow tables (channel: native name, scet_ms, ert_ms, dn, eu) holding every sample the front door
        has for scet in [t0_ms, t1_ms): its record of truth for the interval (FD4)."""

    def health(self) -> dict:
        """Front-door-specific counters for FD5 (for example reconnects)."""
        return {}
