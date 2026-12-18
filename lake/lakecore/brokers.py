"""Where `lakectl ingest` reads frames from: one small interface over Kafka-protocol brokers, NATS JetStream and Apache
Iggy (demo D9). The frames are the same ADR 0008 bytes on every broker; only the envelope differs.

    LAKE_BROKER=kafka  (default)  Kafka or any Kafka-protocol broker such as Nisshi; KAFKA=host:port
    LAKE_BROKER=nats              NATS JetStream; NATS_URL. Stream TLM_RT (subject tlm.rt), TLM_DICT (tlm.dict.<key>)
    LAKE_BROKER=iggy              Apache Iggy; IGGY_URL. Stream tlm, topics rt and dict, partition 0

A source gives (value, offset, ert_ms, headers) in offset order, starting at an offset the lake stored, so `lakectl` keeps
its offsets in the same catalog commit as its files whatever the broker (exactly-once by construction, ADR 0007).
Kafka's offset and timestamp map to the JetStream stream sequence minus one and an `ert` header, and to Iggy's
partition offset and an `ert` header.
"""
import asyncio
import os

BROKER = os.environ.get("LAKE_BROKER", "kafka")
NATS_URL = os.environ.get("NATS_URL", "nats://127.0.0.1:4222")
IGGY_URL = os.environ.get("IGGY_URL", "iggy://iggy:iggy@127.0.0.1:8090")


# ------------------------------------------------------------------------------------------------ Kafka protocol
class KafkaSource:
    def __init__(self, bootstrap, topic, part, start):
        from confluent_kafka import Consumer, TopicPartition
        # earliest: a stored offset below the topic's start must not silently jump to the end (D1 finding)
        self.c = Consumer({"bootstrap.servers": bootstrap, "group.id": "lakectl", "enable.auto.commit": False,
                           "auto.offset.reset": "earliest"})
        self.c.assign([TopicPartition(topic, part, start)])
        self.topic, self.part = topic, part

    def poll(self, n, timeout=1.0):
        out = []
        for m in self.c.consume(n, timeout=timeout):
            if m.error():
                print("kafka error", m.error(), flush=True)
                continue
            out.append((m.value(), m.offset(), m.timestamp()[1], m.headers()))
        return out

    def end_offset(self):
        from confluent_kafka import TopicPartition
        return self.c.get_watermark_offsets(TopicPartition(self.topic, self.part), timeout=1)[1]

    def commit(self, next_offset):
        """D6: copy the lake's offset to Kafka for monitoring tools; the lake's copy stays the one that counts."""
        from confluent_kafka import TopicPartition
        self.c.commit(offsets=[TopicPartition(self.topic, self.part, next_offset)], asynchronous=True)

    def close(self):
        self.c.close()


def kafka_dict(bootstrap, topic):
    from confluent_kafka import Consumer, TopicPartition
    cons = Consumer({"bootstrap.servers": bootstrap, "group.id": f"dict-{os.getpid()}", "enable.auto.commit": False})
    lo, hi = cons.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    out = []
    if hi > lo:
        cons.assign([TopicPartition(topic, 0, lo)])
        got = 0
        while got < hi - lo:
            for m in cons.consume(1000, timeout=2.0):
                got += 1
                if not m.error() and m.value() is not None:
                    out.append((m.key(), m.value()))
    cons.close()
    return out


# ------------------------------------------------------------------------------------------------ NATS JetStream
def _stream_name(subject):
    return {"tlm.rt": "TLM_RT", "tlm.dict": "TLM_DICT"}.get(subject, subject.replace(".", "_").upper())


class NatsSource:
    """An ephemeral pull consumer from stream sequence start+1, no acks: the lake, not the broker, keeps the position."""

    def __init__(self, url, subject, part, start):
        if part:
            raise ValueError("the NATS source has one partition (one subject); run one writer")
        self.loop = asyncio.new_event_loop()
        self.loop.run_until_complete(self._open(url, subject, start))

    async def _open(self, url, subject, start):
        import nats
        from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
        self.nc = await nats.connect(url)
        js = self.nc.jetstream(timeout=30)
        cfg = ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=start + 1,
                             ack_policy=AckPolicy.NONE)
        for _ in range(600):                 # the producer creates the streams (as lakectl init creates Kafka topics)
            try:
                await js.stream_info(_stream_name(subject))
                break
            except Exception:
                await asyncio.sleep(1)
        self.sub = await js.pull_subscribe(subject, durable=None, stream=_stream_name(subject), config=cfg)

    async def _poll(self, n, timeout):
        import nats.errors
        try:
            msgs = await self.sub.fetch(batch=n, timeout=timeout)
        except (asyncio.TimeoutError, nats.errors.TimeoutError):
            return []
        return [(m.data, m.metadata.sequence.stream - 1, int(m.headers["ert"]), None) for m in msgs]

    def poll(self, n, timeout=1.0):
        return self.loop.run_until_complete(self._poll(n, timeout))

    def end_offset(self):                   # D6 lag gauge: not wired for NATS
        return None

    def commit(self, next_offset):
        pass

    def close(self):
        self.loop.run_until_complete(self.nc.close())


def nats_dict(url, subject):
    async def go():
        import nats
        import nats.errors
        from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
        nc = await nats.connect(url)
        js = nc.jetstream(timeout=30)
        try:
            info = await js.stream_info(_stream_name(subject))
        except Exception:
            await nc.close()
            return []
        n, out = info.state.messages, []
        if n:
            sub = await js.pull_subscribe(subject + ".>", durable=None, stream=_stream_name(subject),
                                          config=ConsumerConfig(deliver_policy=DeliverPolicy.ALL, ack_policy=AckPolicy.NONE))
            while len(out) < n:
                try:
                    msgs = await sub.fetch(batch=1000, timeout=2)
                except (asyncio.TimeoutError, nats.errors.TimeoutError):
                    break
                out += [(m.headers["key"].encode(), m.data) for m in msgs]
        await nc.close()
        return out
    return asyncio.run(go())


# ------------------------------------------------------------------------------------------------ Apache Iggy
def _iggy_names(topic):
    return "tlm", {"tlm.rt": "rt", "tlm.dict": "dict"}.get(topic, topic)


def _hval(v):
    return v.value if hasattr(v, "value") else v


class IggySource:
    def __init__(self, url, topic, part, start):
        import apache_iggy as ig
        self.ig = ig
        self.stream, self.topic = _iggy_names(topic)
        self.part, self.next = part, start
        self.loop = asyncio.new_event_loop()
        self.loop.run_until_complete(self._open(url))

    async def _open(self, url):
        self.c = self.ig.IggyClient.from_connection_string(url)
        await self.c.connect()

    async def _poll(self, n, timeout):
        import datetime as dt
        ig = self.ig
        opts = ig.PollOptions(count=n, max_bytes=64 * 1024 * 1024, max_wait=dt.timedelta(seconds=timeout))
        try:
            p = await self.c.poll_messages(self.stream, self.topic, partition_id=self.part,
                                           consumer=ig.Consumer.Single("lakectl"),
                                           polling_strategy=ig.PollingStrategy.Offset(self.next), options=opts)
        except Exception as e:           # topic not created yet
            print("iggy poll:", str(e)[:200], flush=True)
            await asyncio.sleep(timeout)
            return []
        out = []
        for m in p.messages:
            h = {(_hval(k)): _hval(v) for k, v in (m.user_headers() or {}).items()}
            out.append((m.payload(), m.offset(), int(h["ert"]), None))
        if out:
            self.next = out[-1][1] + 1
        return out

    def poll(self, n, timeout=1.0):
        return self.loop.run_until_complete(self._poll(n, timeout))

    def end_offset(self):                   # D6 lag gauge: not wired for Iggy
        return None

    def commit(self, next_offset):
        pass

    def close(self):
        async def go():                       # the SDK makes its awaitables eagerly: they need a running loop
            await self.c.disconnect()
        self.loop.run_until_complete(go())


def iggy_dict(url, topic):
    """Iggy has no compacted topic: read the whole dict topic; the caller keeps the last record per key."""
    import apache_iggy as ig
    stream, name = _iggy_names(topic)

    async def go():
        c = ig.IggyClient.from_connection_string(url)
        await c.connect()
        out, nxt = [], 0
        while True:
            try:
                p = await c.poll_messages(stream, name, partition_id=0, consumer=ig.Consumer.Single("dict"),
                                          polling_strategy=ig.PollingStrategy.Offset(nxt),
                                          options=ig.PollOptions(count=1000, max_bytes=16 * 1024 * 1024))
            except Exception:
                break
            ms = p.messages
            if not ms:
                break
            for m in ms:
                h = {(_hval(k)): _hval(v) for k, v in (m.user_headers() or {}).items()}
                out.append((str(h["key"]).encode(), m.payload()))
            nxt = ms[-1].offset() + 1
        await c.disconnect()
        return out
    return asyncio.run(go())


# ------------------------------------------------------------------------------------------------ entry points
def open_source(topic, part, start, kafka=None):
    if BROKER == "nats":
        return NatsSource(NATS_URL, topic, part, start)
    if BROKER == "iggy":
        return IggySource(IGGY_URL, topic, part, start)
    return KafkaSource(kafka, topic, part, start)


def read_dict(topic, kafka=None):
    """Every (key, value) record ever published on the dictionary topic, oldest first."""
    if BROKER == "nats":
        return nats_dict(NATS_URL, topic)
    if BROKER == "iggy":
        return iggy_dict(IGGY_URL, topic)
    return kafka_dict(kafka, topic)
