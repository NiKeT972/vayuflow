"""Ingest one logical hour from every source into bronze.

Failure semantics:
* a **source** failing (SourceError, timeout, bad payload) is recorded in ops.source_health,
  the run carries on with the other sources and finishes ``partial``;
* a **sink** failing (Mongo/Postgres/disk) is an infrastructure fault: the run is marked
  ``failed`` and the exception propagates so the orchestrator can retry;
* every source failing marks the run ``failed``.

Per page, the write order is Mongo -> lake -> manifest. The manifest row is written last, so
a manifest row means the page is fully landed. With a ``publisher`` (KAFKA_BOOTSTRAP set), the
landed page is then also published to Kafka; publishing never changes the run's status.
"""

from __future__ import annotations

import traceback
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import httpx

from vayuflow.ingest.base import RawPage, Source, SourceError, detect_drift, floor_hour, utc_now
from vayuflow.logs import get_logger
from vayuflow.storage.lake import LakeWriter
from vayuflow.storage.mongo import MongoSink, NullSink
from vayuflow.storage.postgres import OpsStore
from vayuflow.streaming.kafka import Publisher

log = get_logger(__name__)


@dataclass
class IngestResult:
    run_id: str
    status: str
    target_hour: datetime
    metrics: dict[str, Any] = field(default_factory=dict)
    failed_sources: list[str] = field(default_factory=list)


def _land(
    page: RawPage,
    run_id: str,
    ingested_at: datetime,
    mongo: MongoSink | NullSink,
    lake: LakeWriter,
    ops: OpsStore,
) -> None:
    mongo.land(page, run_id, ingested_at)
    path = lake.write(page, run_id, ingested_at)
    ops.upsert_manifest(page, run_id, ingested_at, str(path) if path else None)


def run_ingest(
    *,
    target_hour: datetime,
    sources: Sequence[Source],
    contracts: dict[tuple[str, str], frozenset[str]],
    client: httpx.Client,
    mongo: MongoSink | NullSink,
    lake: LakeWriter,
    ops: OpsStore,
    flow: str = "ingest",
    window: tuple[datetime, datetime] | None = None,
    publisher: Publisher | None = None,
) -> IngestResult:
    """Land ``target_hour`` (or, for backfills, ``window`` labelled as target_hour) in bronze.

    With ``window``, sources fetch the whole [start, end) through ``fetch_range``; a source
    without history (CPCB's snapshot feed) is skipped, not failed.
    """
    hour = floor_hour(target_hour)
    params: dict[str, Any] = {"target_hour": hour.isoformat(), "sources": [s.name for s in sources]}
    if window is not None:
        params["window"] = [window[0].isoformat(), window[1].isoformat()]
    run_id = ops.start_run(flow, params)
    log.info("ingest.start", run_id=run_id, target_hour=hour.isoformat())
    metrics: dict[str, Any] = {"ingest": {}}
    failed: list[str] = []

    try:
        for src in sources:
            fetch_range = getattr(src, "fetch_range", None)
            if window is not None and fetch_range is None:
                metrics["ingest"][src.name] = {"ok": True, "skipped": "no history API"}
                log.info("ingest.source_skipped_no_history", source=src.name)
                continue
            try:
                if window is not None:
                    outcome = fetch_range(client, window[0], window[1], target_hour=hour)
                else:
                    outcome = src.fetch(client, hour)
            except (SourceError, httpx.HTTPError) as exc:
                failed.append(src.name)
                status = getattr(exc, "http_status", None)
                ops.record_health(
                    run_id, src.name, hour, ok=False, http_status=status,
                    requests=getattr(exc, "requests", 0), latency_ms=None, record_count=0,
                    error=f"{type(exc).__name__}: {exc}"[:2000],
                )  # fmt: skip
                metrics["ingest"][src.name] = {"ok": False, "error": str(exc)[:300]}
                log.error("ingest.source_failed", source=src.name, error=str(exc))
                continue

            ingested_at = utc_now()
            for page in outcome.pages:
                _land(page, run_id, ingested_at, mongo, lake, ops)
                if publisher is not None:  # after landing: bronze stays the source of truth
                    publisher.publish(page, run_id, ingested_at)

            # schema drift, per entity across all pages of this source
            by_entity: dict[str, list[dict[str, Any]]] = {}
            for page in outcome.pages:
                by_entity.setdefault(page.entity, []).extend(page.records)
            drift_fields: dict[str, Any] = {}
            for entity, records in by_entity.items():
                expected = contracts.get((src.name, entity))
                if expected is None:
                    continue
                drift = detect_drift(entity, records, expected)
                if drift and drift.any:
                    ops.record_drift(src.name, drift, run_id)
                    drift_fields[entity] = {
                        "added": sorted(drift.added),
                        "missing": sorted(drift.missing),
                    }
                    log.warning("ingest.schema_drift", source=src.name, **drift_fields[entity])

            ops.record_health(
                run_id, src.name, hour, ok=True, http_status=outcome.last_status,
                requests=outcome.requests, latency_ms=outcome.median_latency_ms,
                record_count=outcome.record_count,
            )  # fmt: skip
            metrics["ingest"][src.name] = {
                "ok": True,
                "pages": len(outcome.pages),
                "records": outcome.record_count,
                "requests": outcome.requests,
                **({"schema_drift": drift_fields} if drift_fields else {}),
            }
            log.info("ingest.source_done", source=src.name, **metrics["ingest"][src.name])

    except Exception as exc:
        log.exception("ingest.failed", run_id=run_id)
        try:
            ops.finish_run(
                run_id, "failed", metrics,
                f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=5)}"[:4000],
            )  # fmt: skip
        except Exception:  # Postgres itself may be what died
            log.exception("ingest.finish_run_failed", run_id=run_id)
        raise

    if publisher is not None:
        try:
            metrics["kafka"] = publisher.close()
        except Exception as exc:  # the broker is optional; the landed data is what counts
            metrics["kafka"] = {"error": f"{type(exc).__name__}: {exc}"[:300]}
            log.warning("stream.close_failed", error=metrics["kafka"]["error"])

    if failed and len(failed) == len(sources):
        status = "failed"
    elif failed:
        status = "partial"
    else:
        status = "success"
    err = f"sources failed: {', '.join(failed)}" if failed else None
    ops.finish_run(run_id, status, metrics, err)
    log.info("ingest.done", run_id=run_id, status=status, failed_sources=failed)
    return IngestResult(run_id, status, hour, metrics, failed)
