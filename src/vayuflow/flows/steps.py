"""Pipeline steps and flow bodies, as plain functions.

The Prefect flows in hourly.py / daily.py / backfill.py wrap these steps as tasks (retries,
backoff, observability). Keeping the logic here means it is testable without a Prefect
server and readable without knowing Prefect.

Every step opens its own connections, so a retry after Mongo or Postgres restarts gets a
fresh connection instead of a dead one.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import httpx
import psycopg

from vayuflow import retention
from vayuflow.config import Settings, get_settings
from vayuflow.ingest.base import Source, floor_hour, utc_now
from vayuflow.ingest.runner import IngestResult, run_ingest
from vayuflow.logs import get_logger
from vayuflow.ops import health
from vayuflow.ops.alerts import Alerter
from vayuflow.quality.checks import CheckResult, default_checks, run_checks
from vayuflow.storage import postgres
from vayuflow.storage.lake import LakeWriter
from vayuflow.storage.mongo import MongoSink, NullSink
from vayuflow.transform.silver_job import SilverResult, run_silver

log = get_logger(__name__)
HISTORY_SOURCES = ("openaq", "open_meteo")  # CPCB's feed has no history
# The hourly run looks back only a few hours; OpenAQ often publishes readings later than
# that. The daily run re-pulls this window so late data lands within a day (idempotent).
REPULL_HOURS = 48


@dataclass
class Deps:
    """Factories for everything a step touches. Tests override these."""

    settings: Settings = field(default_factory=get_settings)

    @contextmanager
    def pg(self) -> Iterator[psycopg.Connection[Any]]:
        with postgres.connect(self.settings.postgres_dsn) as conn:
            yield conn

    def mongo(self) -> MongoSink | NullSink:
        from vayuflow.storage import mongo

        return mongo.make_sink(self.settings.mongo_uri, self.settings.mongo_db)

    def lake(self) -> LakeWriter:
        return LakeWriter(self.settings.lake_root)

    def http(self) -> httpx.Client:
        from vayuflow.ingest.http import make_client

        return make_client()

    def sources(self, names: list[str] | None = None) -> list[Source]:
        from vayuflow.ingest.registry import build_sources

        return build_sources(self.settings, names)[0]

    def alerter(self, conn: psycopg.Connection[Any] | None) -> Alerter:
        s = self.settings
        token = s.telegram_bot_token.get_secret_value() if s.telegram_bot_token else None
        return Alerter(conn, token, s.telegram_chat_id)

    def dbt(self, args: list[str]) -> bool:
        from vayuflow.transform.dbt_runner import dbt_env, run_dbt

        s = self.settings
        env = dbt_env(s.postgres_host, s.postgres_port, s.postgres_user,
                      s.postgres_password.get_secret_value(), s.postgres_db,
                      s.postgres_sslmode)  # fmt: skip
        return run_dbt(args, env)


# ---------------------------------------------------------------------------------- steps
def step_ingest(
    deps: Deps,
    hour: datetime,
    sources: list[str] | None = None,
    window: tuple[datetime, datetime] | None = None,
    flow: str = "ingest",
) -> IngestResult:
    from vayuflow.streaming.kafka import make_publisher

    srcs = deps.sources(sources)
    with deps.pg() as conn, deps.http() as client:
        res = run_ingest(
            target_hour=hour, sources=srcs, contracts=_contracts(), client=client,
            mongo=deps.mongo(), lake=deps.lake(), ops=postgres.OpsStore(conn), flow=flow,
            window=window, publisher=make_publisher(deps.settings),
        )  # fmt: skip
    if res.status == "failed":  # every source failed: worth a retry
        raise RuntimeError(f"ingest failed for every source: {res.failed_sources}")
    return res


def step_silver(deps: Deps, start: datetime, end: datetime) -> SilverResult:
    from vayuflow.transform.base import get_engine

    with deps.pg() as conn:
        return run_silver(conn=conn, lake_root=deps.settings.lake_root, start=start, end=end,
                          engine=get_engine(deps.settings.silver_engine))  # fmt: skip


def step_dbt(deps: Deps, args: list[str]) -> None:
    if not deps.dbt(args):
        raise RuntimeError(f"dbt {' '.join(args)} failed")


def step_dq(deps: Deps, run_id: str, sources: list[str], freshness: bool) -> list[CheckResult]:
    with deps.pg() as conn:
        return run_checks(conn, default_checks(sources, freshness=freshness),
                          run_id=run_id, as_of=utc_now())  # fmt: skip


def step_publish_status(deps: Deps) -> None:
    """Export status.json and, if VERCEL_TOKEN is set, deploy it. Never fails the run: the
    status page is a view of the pipeline, not part of it."""
    s = deps.settings
    if not getattr(s, "status_export", False):
        return
    from vayuflow import status

    try:
        with deps.pg() as conn:
            status.export_status(conn)
    except Exception as exc:
        log.warning("status.export_failed", error=f"{type(exc).__name__}: {exc}"[:300])
        return
    token = getattr(s, "vercel_token", None)
    if token:
        status.deploy(token.get_secret_value())


@dataclass
class Steps:
    """The callables a flow body uses: plain functions here, Prefect tasks in flows/."""

    ingest: Callable[..., IngestResult] = step_ingest
    silver: Callable[..., SilverResult] = step_silver
    dbt: Callable[..., None] = step_dbt
    dq: Callable[..., list[CheckResult]] = step_dq
    publish: Callable[..., None] = step_publish_status


def _contracts() -> dict[tuple[str, str], frozenset[str]]:
    from vayuflow.ingest.registry import CONTRACTS

    return CONTRACTS


def _fail(
    deps: Deps, flow: str, run_id: str | None, stage: str, exc: BaseException, *,
    attempt: int, will_retry: bool,
) -> None:  # fmt: skip
    """Record the failure and alert. Must work even when Postgres is what died."""
    msg = f"{flow} attempt {attempt} failed in {stage}: {type(exc).__name__}: {exc}"[:600]
    msg += " Retrying." if will_retry else " No retries left."
    try:
        with deps.pg() as conn:
            if run_id:
                postgres.OpsStore(conn).finish_run(run_id, "failed", {"failed_stage": stage},
                                                   msg)  # fmt: skip
            deps.alerter(conn).send(f"run_failed:{flow}", "critical", msg, run_id=run_id,
                                    cooldown=timedelta(0))  # fmt: skip
    except psycopg.Error:
        deps.alerter(None).send(f"run_failed:{flow}", "critical", msg, cooldown=timedelta(0))


# ------------------------------------------------------------------------------ flow bodies
def run_hourly(
    deps: Deps,
    target_hour: datetime | None = None,
    sources: list[str] | None = None,
    *,
    steps: Steps | None = None,
    attempt: int = 1,
    max_attempts: int = 1,
) -> str:
    """ingest -> silver -> dbt -> DQ -> alerts for one hour. Returns the run status."""
    t = steps or Steps()
    hour = floor_hour(target_hour or utc_now())
    enabled = [s.name for s in deps.sources(sources)]
    run_id: str | None = None
    stage = "start"
    metrics: dict[str, Any] = {}
    try:
        with deps.pg() as conn:
            run_id = postgres.OpsStore(conn).start_run(
                "hourly_pipeline", {"target_hour": hour.isoformat(), "sources": enabled,
                                    "attempt": attempt}
            )  # fmt: skip
        stage = "ingest"
        ing = t.ingest(deps, hour, sources, None, "ingest")
        metrics["ingest"] = {"run_id": ing.run_id, "status": ing.status,
                             "failed_sources": ing.failed_sources}  # fmt: skip
        stage = "silver"
        sil = t.silver(deps, hour, hour + timedelta(hours=1))
        metrics["silver"] = {"run_id": sil.run_id, "loaded": sil.loaded}
        stage = "dbt"
        t.dbt(deps, ["build"])
        stage = "dq"
        dq = t.dq(deps, run_id, enabled, True)
        stage = "alerts"
        with deps.pg() as conn:
            alerter = deps.alerter(conn)
            raised = health.evaluate(conn, alerter, run_id=run_id, sources=enabled,
                                     failed_sources=ing.failed_sources, dq=dq)  # fmt: skip
            crit = [r.name for r in dq if r.critical_failure]
            metrics["dq"] = {"checks": len(dq), "failed": [r.name for r in dq if not r.passed],
                             "critical": crit}  # fmt: skip
            metrics["alerts"] = raised
            status = "partial" if (ing.failed_sources or crit) else "success"
            problems = [f"sources failed: {ing.failed_sources}"] if ing.failed_sources else []
            problems += [f"DQ critical: {crit}"] if crit else []
            postgres.OpsStore(conn).finish_run(run_id, status, metrics,
                                               "; ".join(problems) or None)  # fmt: skip
            if attempt > 1:
                alerter.send("recovered:hourly_pipeline", "info",
                             f"hourly_pipeline recovered on attempt {attempt} ({status}).",
                             run_id=run_id, cooldown=timedelta(0))  # fmt: skip
        log.info("hourly.done", run_id=run_id, status=status, **metrics)
    except Exception as exc:
        _fail(deps, "hourly_pipeline", run_id, stage, exc, attempt=attempt,
              will_retry=attempt < max_attempts)  # fmt: skip
        raise
    try:
        t.publish(deps)
    except Exception as exc:
        log.warning("status.publish_failed", error=f"{type(exc).__name__}: {exc}"[:300])
    return status


def run_daily(deps: Deps, *, steps: Steps | None = None) -> dict[str, Any]:
    """Re-pull the last 48 h (late data), DQ sweep, and a Telegram summary of the last 24 h."""
    t = steps or Steps()
    with deps.pg() as conn:
        run_id = postgres.OpsStore(conn).start_run("daily_rollup", {})
    try:
        now = floor_hour(utc_now())
        try:  # recorded as its own backfill run; a failure here must not lose the summary
            rp = run_backfill(deps, now - timedelta(hours=REPULL_HOURS), now,
                              chunk_hours=REPULL_HOURS, steps=t, build_marts=True)  # fmt: skip
            repull: dict[str, Any] = {"status": "partial" if rp["incomplete_chunks"] else "success",
                                      "backfill_id": rp["backfill_id"]}  # fmt: skip
        except Exception as exc:
            repull = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"[:300]}
        enabled = [s.name for s in deps.sources()]
        dq = t.dq(deps, run_id, enabled, True)
        days = getattr(deps.settings, "retention_days", None)
        with deps.pg() as conn:
            pruned = retention.prune(conn, days, utc_now()) if days else None
            runs = dict(conn.execute(
                """SELECT status, count(*) FROM ops.pipeline_runs
                   WHERE flow = 'hourly_pipeline' AND started_at > now() - interval '24 hours'
                   GROUP BY 1"""
            ).fetchall())  # fmt: skip
            city = None  # marts may not exist yet (fresh database, dbt not built)
            if conn.execute("SELECT to_regclass('marts.agg_city_aqi_hourly')").fetchone()[0]:
                city = conn.execute(
                    """SELECT round(avg(city_aqi)), max(max_station_aqi)
                       FROM marts.agg_city_aqi_hourly
                       WHERE observed_hour > now() - interval '24 hours'"""
                ).fetchone()
            passed = sum(r.passed for r in dq)
            summary = {"runs": runs, "repull_48h": repull,
                       "dq_pass_rate": round(100 * passed / max(len(dq), 1), 1),
                       "city_aqi_avg": city[0] if city else None,
                       "max_station_aqi": city[1] if city else None,
                       "pruned": pruned}  # fmt: skip
            text = (
                f"daily summary: hourly runs {runs or 'none'}; 48 h re-pull {repull['status']}; "
                f"DQ {passed}/{len(dq)} passed; "
                f"city AQI 24 h avg {summary['city_aqi_avg']}, worst station "
                f"{summary['max_station_aqi']}."
            )
            deps.alerter(conn).send("daily_summary", "info", text, run_id=run_id,
                                    cooldown=timedelta(hours=20))  # fmt: skip
            postgres.OpsStore(conn).finish_run(run_id, "success", {"daily": summary})
        return summary
    except Exception as exc:
        _fail(deps, "daily_rollup", run_id, "daily", exc, attempt=1, will_retry=False)
        raise


def backfill_id(start: datetime, end: datetime, sources: list[str], chunk_hours: int) -> str:
    key = json.dumps([start.isoformat(), end.isoformat(), sorted(sources), chunk_hours])
    return hashlib.sha256(key.encode()).hexdigest()[:16]


def run_backfill(
    deps: Deps,
    start: datetime,
    end: datetime,
    *,
    chunk_hours: int = 720,
    sources: list[str] | None = None,
    steps: Steps | None = None,
    build_marts: bool = True,
) -> dict[str, Any]:
    """Reprocess [start, end) from source history in chunks, resumably.

    Each chunk is fetched as one window (rate-limited by the OpenAQ limiter), landed in
    bronze under target_hour = chunk start, run through silver, then checkpointed. Re-running
    the same backfill skips checkpointed chunks, so a crash costs at most one chunk.
    """
    t = steps or Steps()
    start, end = floor_hour(start), floor_hour(end)
    srcs = [s.name for s in deps.sources(sources or list(HISTORY_SOURCES))]
    bid = backfill_id(start, end, srcs, chunk_hours)
    with deps.pg() as conn:
        done = {r[0] for r in conn.execute(
            "SELECT chunk_start FROM ops.backfill_checkpoints WHERE backfill_id = %s", (bid,)
        ).fetchall()}  # fmt: skip
        run_id = postgres.OpsStore(conn).start_run(
            "backfill", {"start": start.isoformat(), "end": end.isoformat(), "sources": srcs,
                         "chunk_hours": chunk_hours, "backfill_id": bid,
                         "resumed_chunks": len(done)}
        )  # fmt: skip
    chunks: list[tuple[datetime, datetime]] = []
    c = start
    while c < end:
        chunks.append((c, min(c + timedelta(hours=chunk_hours), end)))
        c += timedelta(hours=chunk_hours)
    todo = [ch for ch in chunks if ch[0] not in done]
    log.info("backfill.start", backfill_id=bid, chunks=len(chunks), todo=len(todo))

    stage = "chunks"
    try:
        incomplete: list[dict[str, Any]] = []
        for cs, ce in todo:
            ing = t.ingest(deps, cs, srcs, (cs, ce), "backfill_ingest")
            sil = t.silver(deps, cs, cs + timedelta(hours=1))
            log.info("backfill.chunk_done", backfill_id=bid, chunk_start=cs.isoformat(),
                     failed_sources=ing.failed_sources)  # fmt: skip
            if ing.failed_sources:
                # No checkpoint: re-running the same backfill retries this chunk instead of
                # skipping it as done (what loaded is kept; re-loading it is idempotent).
                incomplete.append({"chunk_start": cs.isoformat(),
                                   "failed_sources": ing.failed_sources})  # fmt: skip
                continue
            with deps.pg() as conn:
                conn.execute(
                    """INSERT INTO ops.backfill_checkpoints
                         (backfill_id, chunk_start, chunk_end, params, ingest_run_id,
                          silver_run_id, counts)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (backfill_id, chunk_start) DO NOTHING""",
                    (bid, cs, ce, json.dumps({"sources": srcs}), ing.run_id, sil.run_id,
                     json.dumps(sil.counts)),
                )  # fmt: skip
        dq: list[CheckResult] = []
        if build_marts:
            stage = "dbt"
            t.dbt(deps, ["build"])
            stage = "dq"
            dq = t.dq(deps, run_id, srcs, False)
        summary = {"backfill_id": bid, "chunks": len(chunks), "processed": len(todo),
                   "skipped_done": len(chunks) - len(todo),
                   "incomplete_chunks": incomplete,
                   "dq_failed": [r.name for r in dq if not r.passed]}  # fmt: skip
        status = "partial" if incomplete else "success"
        problem = (f"{len(incomplete)} chunk(s) incomplete; re-run the same backfill to retry"
                   if incomplete else None)  # fmt: skip
        with deps.pg() as conn:
            postgres.OpsStore(conn).finish_run(run_id, status, {"backfill": summary}, problem)
            if incomplete:
                deps.alerter(conn).send(f"partial:backfill:{bid}", "warn",
                                        f"backfill {bid}: {problem}.", run_id=run_id)  # fmt: skip
        log.info("backfill.done", **summary)
        return summary
    except Exception as exc:
        _fail(deps, "backfill", run_id, stage, exc, attempt=1, will_retry=False)
        raise
