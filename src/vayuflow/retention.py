"""Delete warehouse rows older than RETENTION_DAYS.

Only the hosted copy sets it, to stay inside Supabase's free 0.5 GB; the laptop keeps the full
history. Deleting a pipeline run cascades to its source-health, DQ and reconciliation rows.
dbt rebuilds the daily aggregates from what remains, so nothing downstream goes stale.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import psycopg
from psycopg import sql

from vayuflow.logs import get_logger

log = get_logger(__name__)

# (table, the UTC timestamp column that ages it out). Facts before the runs they cite.
TABLES: tuple[tuple[str, str], ...] = (
    ("silver.readings_hourly", "observed_hour"),
    ("silver.weather_hourly", "observed_hour"),
    ("silver.quarantine_readings", "observed_hour"),
    ("intermediate.int_station_aqi_hourly", "observed_hour"),
    ("marts.fact_readings_hourly", "observed_hour"),
    ("marts.fact_weather_hourly", "observed_hour"),
    ("bronze_meta.ingest_manifest", "target_hour"),
    ("ops.backfill_checkpoints", "chunk_end"),
    ("ops.alerts", "raised_at"),
    ("ops.pipeline_runs", "started_at"),
)


def prune(conn: psycopg.Connection[Any], days: int, now: datetime) -> dict[str, int]:
    """Delete rows older than ``now - days``; returns rows deleted per table."""
    if days < 2:  # the daily re-pull reaches back 48 h; never delete what it reloads
        raise ValueError(f"retention_days must be at least 2, got {days}")
    cutoff = now - timedelta(days=days)
    deleted: dict[str, int] = {}
    for table, column in TABLES:
        if conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0] is None:
            continue  # marts not built yet on a fresh database
        schema, name = table.split(".")
        cur = conn.execute(
            sql.SQL("DELETE FROM {}.{} WHERE {} < %s").format(
                sql.Identifier(schema), sql.Identifier(name), sql.Identifier(column)
            ),
            (cutoff,),
        )
        deleted[table] = cur.rowcount
    conn.commit()
    log.info("retention.pruned", days=days, cutoff=cutoff.isoformat(), deleted=deleted)
    return deleted
