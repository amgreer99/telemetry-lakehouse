"""Dagster runs as OpenTelemetry (demo D6). Dagster 1.13 has no OpenTelemetry export of its own (its package has no
opentelemetry dependency or code), so this is the small amount of custom code that the wiki's open question asked
about: a run-status sensor that turns each finished run into one span with a child per step (real start and end
times from Dagster's event log) and three metrics. No-op unless OTEL_EXPORTER_OTLP_ENDPOINT is set.

Dagster's own run records stay authoritative; this only copies a summary to the Collector so that pipeline runs sit
next to the writer's metrics and traces.
"""
from dagster import DagsterRunStatus, DefaultSensorStatus, RunStatusSensorContext, run_status_sensor

from lakecore import otel


def export_run(instance, run):
    """One span for the run, one child per step, plus lake.pipeline.* metrics. Returns the number of spans sent."""
    if not otel.setup("dagster"):
        return 0
    from opentelemetry.trace import Status, StatusCode
    stats = instance.get_run_stats(run.run_id)
    steps = instance.get_run_step_stats(run.run_id)
    ok = run.status == DagsterRunStatus.SUCCESS
    a = {"dagster.job": run.job_name, "dagster.status": run.status.value}
    t0 = int((stats.start_time or stats.launch_time or 0) * 1e9)
    t1 = int((stats.end_time or 0) * 1e9)
    root = otel.tracer.start_span(f"run {run.job_name}", start_time=t0, attributes={
        **a, "dagster.run_id": run.run_id, "dagster.steps_succeeded": stats.steps_succeeded,
        "dagster.steps_failed": stats.steps_failed, "dagster.materializations": stats.materializations})
    from opentelemetry import trace
    ctx = trace.set_span_in_context(root)
    n = 1
    for s in steps:
        sp = otel.tracer.start_span(f"step {s.step_key}", context=ctx, start_time=int((s.start_time or 0) * 1e9),
                                    attributes={"dagster.step": s.step_key, "dagster.step_status": str(s.status.value)})
        if s.status and s.status.value == "FAILURE":
            sp.set_status(Status(StatusCode.ERROR))
        sp.end(end_time=int((s.end_time or s.start_time or 0) * 1e9))
        n += 1
    if not ok:
        root.set_status(Status(StatusCode.ERROR))
    root.end(end_time=t1 or None)
    otel.counter("lake.pipeline.runs", "{run}", "Dagster runs finished").add(1, a)
    otel.counter("lake.pipeline.step_failures", "{step}", "Failed steps").add(stats.steps_failed, a)
    if stats.start_time and stats.end_time:
        otel.histogram("lake.pipeline.run.duration", "s", "Run wall time",
                       [1, 5, 15, 60, 300, 900, 3600]).record(stats.end_time - stats.start_time, a)
    otel.flush()
    return n


@run_status_sensor(run_status=DagsterRunStatus.SUCCESS, name="otel_runs_success", minimum_interval_seconds=30,
                   default_status=DefaultSensorStatus.RUNNING)
def otel_runs_success(context: RunStatusSensorContext):
    export_run(context.instance, context.dagster_run)


@run_status_sensor(run_status=DagsterRunStatus.FAILURE, name="otel_runs_failure", minimum_interval_seconds=30,
                   default_status=DefaultSensorStatus.RUNNING)
def otel_runs_failure(context: RunStatusSensorContext):
    export_run(context.instance, context.dagster_run)
