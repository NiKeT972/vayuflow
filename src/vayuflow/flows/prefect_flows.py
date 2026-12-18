"""Prefect 3 flows. Thin wrappers: the logic lives in flows/steps.py.

- hourly_pipeline: ingest -> silver -> dbt -> DQ -> alerts. Tasks retry with exponential
  backoff (a blip in Mongo or an API is absorbed inside the run); the flow itself retries
  once after 2 minutes (a longer outage), alerting on each failed attempt.
- daily_rollup: 48 h re-pull of late data, DQ sweep, Telegram summary.
- backfill: chunked, rate-limited, resumable from ops.backfill_checkpoints.

`vayuflow serve` registers all three with the Prefect server: hourly at :10 with a
concurrency limit of 1 (runs never overlap), daily at 01:00 IST, backfill on demand.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run
from prefect.tasks import exponential_backoff

from vayuflow.flows import steps as st

_task_kw: dict[str, Any] = {"cache_policy": NO_CACHE, "retry_jitter_factor": 0.2}
ingest_task = task(
    st.step_ingest,
    name="ingest",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=10),
    **_task_kw,
)
silver_task = task(
    st.step_silver,
    name="silver",
    retries=2,
    retry_delay_seconds=exponential_backoff(backoff_factor=10),
    **_task_kw,
)
dbt_task = task(st.step_dbt, name="dbt", retries=1, retry_delay_seconds=30, **_task_kw)
dq_task = task(st.step_dq, name="dq_checks", retries=1, retry_delay_seconds=10, **_task_kw)
publish_task = task(st.step_publish_status, name="publish_status", **_task_kw)
PREFECT_STEPS = st.Steps(ingest=ingest_task, silver=silver_task, dbt=dbt_task, dq=dq_task,
                         publish=publish_task)  # fmt: skip

HOURLY_FLOW_RETRIES = 1


def _parse(ts: str | None) -> datetime | None:
    return None if ts is None else datetime.fromisoformat(ts.replace("Z", "+00:00"))


@flow(name="hourly_pipeline", retries=HOURLY_FLOW_RETRIES, retry_delay_seconds=120)
def hourly_pipeline(target_hour: str | None = None, sources: list[str] | None = None) -> str:
    return st.run_hourly(
        st.Deps(), _parse(target_hour), sources, steps=PREFECT_STEPS,
        attempt=flow_run.run_count or 1, max_attempts=HOURLY_FLOW_RETRIES + 1,
    )  # fmt: skip


@flow(name="daily_rollup", retries=1, retry_delay_seconds=300)
def daily_rollup() -> dict[str, Any]:
    return st.run_daily(st.Deps(), steps=PREFECT_STEPS)


@flow(name="backfill", retries=2, retry_delay_seconds=60)
def backfill(start: str, end: str, chunk_hours: int = 720,
             sources: list[str] | None = None) -> dict[str, Any]:  # fmt: skip
    s, e = _parse(start), _parse(end)
    assert s is not None and e is not None
    return st.run_backfill(st.Deps(), s, e, chunk_hours=chunk_hours, sources=sources,
                           steps=PREFECT_STEPS)  # fmt: skip


def serve() -> None:
    from prefect import serve as prefect_serve

    prefect_serve(
        hourly_pipeline.to_deployment(name="hourly", cron="10 * * * *", concurrency_limit=1),
        daily_rollup.to_deployment(name="daily", cron="30 19 * * *"),  # 19:30 UTC = 01:00 IST
        backfill.to_deployment(name="backfill", concurrency_limit=1),
    )
