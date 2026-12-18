"""Front-door connectors: one contract (lakehouse-wiki ADR 0021, FD1-FD6), one connector per front door.

    contract.py   what a connector provides: NativeChannel (its dictionary, FD2), PacketSamples (decoded realtime
                  values, FD3), narrow interval tables (completeness, FD4), and the channel Registry that maps native
                  names to the lake's channel_id
    emitter.py    the generic half every connector shares: 0008 layouts on tlm.<source>.dict, typed frames on
                  tlm.<source>.rt, FD4 batch files and manifests in the landing directory, FD5 counters on /metrics
    synthetic.py  the testbed's synthetic spacecraft as a front door (the control: no front door in the way)
    yamcs.py      Yamcs: XTCE export, WebSocket parameter subscription, Parameter Archive pull (out of process)
    fprime.py     F Prime GDS: JSON dictionary, data-handler plugin, recv.bin through the GDS's own decoder
    __main__.py   python -m frontdoor {dictionary,realtime,export,registry} --connector ...

A front door changes only what is in its own module; nothing from L2 up knows which one produced the data.
All data in tests and demos is synthetic.
"""
