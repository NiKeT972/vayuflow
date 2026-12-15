"""Postgres access: migrations and the ops/bronze_meta tables."""

from __future__ import annotations

import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from vayuflow.ingest.base import Drift, RawPage
from vayuflow.logs import get_logger

log = get_logger(__name__)

DDL_DIR = Path(__file__).resolve().parents[3] / "sql" / "ddl"


def connect(dsn: str, *, connect_timeout: int = 5) -> psycopg.Connection[Any]:
    return psycopg.connect(dsn, autocommit=True, connect_timeout=connect_timeout)


def migrate(conn: psycopg.Connection[Any], ddl_dir: Path = DDL_DIR) -> list[str]:
    applied = []
    for f in sorted(ddl_dir.glob("*.sql")):
        conn.execute(f.read_text(encoding="utf-8"))  # type: ignore[arg-type]
        applied.append(f.name)
    log.info("db.migrated", files=applied)
    return applied


class OpsStore:
    def __init__(self, conn: psycopg.Connection[Any]) -> None:
        self.conn = conn

    # -- runs -------------------------------------------------------------------
    def start_run(self, flow: str, params: dict[str, Any]) -> str:
        run_id = str(uuid.uuid4())
        self.conn.execute(
            "INSERT INTO ops.pipeline_runs (run_id, flow, params) VALUES (%s, %s, %s)",
            (run_id, flow, Jsonb(params)),
        )
        return run_id

    def finish_run(
        self, run_id: str, status: str, metrics: dict[str, Any], error: str | None = None
    ) -> None:
        self.conn.execute(
            """UPDATE ops.pipeline_runs
                  SET ended_at = now(), status = %s, stage_metrics = %s, error_message = %s
                WHERE run_id = %s""",
            (status, Jsonb(metrics), error, run_id),
        )

    # -- source health ----------------------------------------------------------
    def record_health(
        self,
        run_id: str,
        source: str,
        target_hour: datetime,
        *,
        ok: bool,
        http_status: int | None,
        requests: int,
        latency_ms: int | None,
        record_count: int,
        error: str | None = None,
    ) -> None:
        self.conn.execute(
            """INSERT INTO ops.source_health
                 (run_id, source, target_hour, ok, http_status, requests, latency_ms,
                  record_count, error)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (run_id, source) DO UPDATE SET
                 ok = EXCLUDED.ok, http_status = EXCLUDED.http_status,
                 requests = EXCLUDED.requests, latency_ms = EXCLUDED.latency_ms,
                 record_count = EXCLUDED.record_count, error = EXCLUDED.error,
                 checked_at = now()""",
            (run_id, source, target_hour, ok, http_status, requests, latency_ms, record_count,
             error),
        )  # fmt: skip

    # -- bronze manifest --------------------------------------------------------
    def upsert_manifest(
        self, page: RawPage, run_id: str, ingested_at: datetime, lake_path: str | None
    ) -> None:
        self.conn.execute(
            """INSERT INTO bronze_meta.ingest_manifest
                 (source, request_key, target_hour, endpoint, params, run_id, ingested_at,
                  http_status, record_count, content_hash, lake_path)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (source, request_key) DO UPDATE SET
                 run_id = EXCLUDED.run_id, ingested_at = EXCLUDED.ingested_at,
                 http_status = EXCLUDED.http_status, record_count = EXCLUDED.record_count,
                 content_hash = EXCLUDED.content_hash, lake_path = EXCLUDED.lake_path""",
            (page.source, page.request_key, page.target_hour, page.endpoint, Jsonb(page.params),
             run_id, ingested_at, page.http_status, len(page.records), page.content_hash,
             lake_path),
        )  # fmt: skip

    # -- schema drift -----------------------------------------------------------
    def record_drift(self, source: str, drift: Drift, run_id: str) -> None:
        rows = [(f, "added") for f in sorted(drift.added)] + [
            (f, "missing") for f in sorted(drift.missing)
        ]
        for field, change in rows:
            self.conn.execute(
                """INSERT INTO ops.schema_drift (source, entity, field, change, last_run_id)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (source, entity, field, change) DO UPDATE SET
                     last_seen = now(), last_run_id = EXCLUDED.last_run_id,
                     occurrences = ops.schema_drift.occurrences + 1""",
                (source, drift.entity, field, change, run_id),
            )
