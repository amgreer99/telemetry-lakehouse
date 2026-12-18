"""Dagster definitions (D12): the dbt project as assets, plus the writer's day-closing job.

  dbt_build       every 10 min: dbt build (arrival watermark -> only days with new arrivals recompute)
  close_due_days  hourly at :05: lakectl close-due (replay closes every past day still live), then dbt_build runs next
Open http://localhost:3000 to see the asset graph, runs and logs.
"""
import subprocess
from pathlib import Path

from dagster import (AssetExecutionContext, DefaultScheduleStatus, Definitions, OpExecutionContext, ScheduleDefinition,
                     define_asset_job, job, op)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

try:      # D6: finished runs as OTel spans and metrics when OTEL_EXPORTER_OTLP_ENDPOINT is set
    from orchestration.otel_runs import otel_runs_failure, otel_runs_success
except ImportError:   # `dagster dev -f orchestration/defs.py` puts this file's folder on sys.path
    from otel_runs import otel_runs_failure, otel_runs_success

PROJECT = DbtProject(project_dir=Path(__file__).parent.parent, profiles_dir=Path(__file__).parent.parent)


@dbt_assets(manifest=PROJECT.manifest_path)
def lake_pipelines(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@op
def close_due(context: OpExecutionContext):
    r = subprocess.run(["python", "-m", "lakectl", "close-due"], capture_output=True, text=True, cwd="/opt/lake/lake")
    context.log.info(r.stdout[-4000:] or "(no output)")
    if r.returncode:
        raise RuntimeError(r.stderr[-4000:])


@job
def close_due_days():
    close_due()


dbt_build = define_asset_job("dbt_build", selection="*")

defs = Definitions(
    assets=[lake_pipelines],
    jobs=[dbt_build, close_due_days],
    schedules=[
        ScheduleDefinition(job=dbt_build, cron_schedule="*/10 * * * *", default_status=DefaultScheduleStatus.RUNNING),
        ScheduleDefinition(job=close_due_days, cron_schedule="5 * * * *", default_status=DefaultScheduleStatus.RUNNING),
    ],
    sensors=[otel_runs_success, otel_runs_failure],
    resources={"dbt": DbtCliResource(project_dir=PROJECT)},
)
