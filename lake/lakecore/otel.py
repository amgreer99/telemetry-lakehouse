"""OpenTelemetry for the lake's own services (demo D6, layer L10, seam S12). Telemetry about the lake, not telemetry.

Off unless OTEL_EXPORTER_OTLP_ENDPOINT is set (e.g. http://collector:4318) and LAKE_OTEL is not 0. When off, or when the
opentelemetry packages are missing, every helper here is a no-op, so the writer's behaviour and output do not change.

Everything goes to one local Collector over OTLP/HTTP; which backend stores it is the Collector's business
(testbed/d6/collector.yaml), so changing the backend never touches a service.

Names follow the OTel conventions where they exist (messaging.* for Kafka, status still Development) and use the
lake.* prefix for our own counters. See docs/d6-observability.md for the list and what each answers.
"""
import contextlib
import os
import time

ENABLED = bool(os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")) and os.environ.get("LAKE_OTEL", "1") != "0"
_ready = False
tracer = meter = None


def setup(service):
    """Install the SDK once per process. Returns True when telemetry is on."""
    global _ready, tracer, meter, ENABLED
    if not ENABLED:
        return False
    if _ready:
        return True
    try:
        from opentelemetry import metrics, trace
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        ENABLED = False
        return False
    attrs = {"service.name": os.environ.get("OTEL_SERVICE_NAME", service), "service.namespace": "lake",
             "deployment.environment.name": os.environ.get("LAKE_ENV", "testbed")}
    part = os.environ.get("LAKECTL_PARTITION")
    if part is not None:
        import socket                    # hostname = container id, so runs and workers never share a series
        attrs["service.instance.id"] = f"{service}-p{part}-{socket.gethostname()}"
    res = Resource.create(attrs)
    every_ms = int(os.environ.get("OTEL_METRIC_EXPORT_INTERVAL", "10000"))
    metrics.set_meter_provider(MeterProvider(resource=res, metric_readers=[
        PeriodicExportingMetricReader(OTLPMetricExporter(), export_interval_millis=every_ms)]))
    tp = TracerProvider(resource=res)
    tp.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(tp)
    tracer = trace.get_tracer("lake")
    meter = metrics.get_meter("lake")
    _ready = True
    return True


def flush():
    if not _ready:
        return
    from opentelemetry import metrics, trace
    with contextlib.suppress(Exception):
        trace.get_tracer_provider().force_flush(10_000)
    with contextlib.suppress(Exception):
        metrics.get_meter_provider().force_flush(10_000)


class _Null:
    def add(self, *a, **k): pass
    def record(self, *a, **k): pass
    def set_attribute(self, *a, **k): pass
    def set_attributes(self, *a, **k): pass
    def add_event(self, *a, **k): pass
    def record_exception(self, *a, **k): pass
    def set_status(self, *a, **k): pass


NULL = _Null()


def counter(name, unit="1", desc=""):
    return meter.create_counter(name, unit=unit, description=desc) if _ready else NULL


def histogram(name, unit="s", desc="", bounds=None):
    if not _ready:
        return NULL
    kw = {"explicit_bucket_boundaries_advisory": bounds} if bounds else {}
    return meter.create_histogram(name, unit=unit, description=desc, **kw)


def gauge(name, callback, unit="1", desc=""):
    """callback() -> list of (value, attributes)."""
    if not _ready:
        return
    from opentelemetry.metrics import Observation
    meter.create_observable_gauge(name, callbacks=[lambda _o: [Observation(v, a) for v, a in callback()]],
                                  unit=unit, description=desc)


@contextlib.contextmanager
def span(name, kind=None, parent=None, links=None, **attrs):
    """A span when telemetry is on, else a no-op. parent is a Context (from extract()), links a list of SpanContexts."""
    if not _ready:
        yield NULL
        return
    from opentelemetry import trace
    from opentelemetry.trace import Link, SpanKind
    k = getattr(SpanKind, kind) if kind else SpanKind.INTERNAL
    with tracer.start_as_current_span(name, context=parent, kind=k, links=[Link(s) for s in (links or [])],
                                      attributes={a: v for a, v in attrs.items() if v is not None}) as s:
        yield s


def extract(headers):
    """Trace context from Kafka message headers (list of (key, bytes)), or None."""
    if not _ready or not headers:
        return None
    from opentelemetry.propagate import extract as _x
    carrier = {k: v.decode() for k, v in headers if k in ("traceparent", "tracestate")}
    return _x(carrier) if carrier else None


def span_context(ctx):
    from opentelemetry import trace
    return trace.get_current_span(ctx).get_span_context()


class Timer:
    def __init__(self):
        self.t = time.perf_counter()

    def __call__(self):
        return time.perf_counter() - self.t


class Stage:
    """A span opened and closed by hand, for stages that do not fit one `with` block. end() is idempotent, so a
    `finally` can close whatever is still open after an error."""

    def __init__(self, name, **attrs):
        self._cm = span(name, **attrs)
        self.span = self._cm.__enter__()
        self._open = True

    def end(self, error=None):
        if self._open:
            self._open = False
            if error is not None:
                self._cm.__exit__(type(error), error, error.__traceback__)
            else:
                self._cm.__exit__(None, None, None)
