"""Bronze -> silver for a window of logical (target) hours.

1. parse bronze partitions for [start, end)          (engine)
2. resolve station keys, upsert silver.station_map    (driver; tens of stations)
3. dedupe, quarantine, stuck/spike flags              (engine)
4. load silver in one transaction                     (COPY + upsert)
5. reconcile: bronze_rows = loaded + quarantined + duplicates, per source

An unbalanced reconciliation fails the run: it means rows went missing inside the job.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg

from vayuflow.ingest.registry import ALL_SOURCES
from vayuflow.logs import get_logger
from vayuflow.quality.checks import CheckResult, record_result
from vayuflow.quality.schemas import validate_batch
from vayuflow.storage import silver as store
from vayuflow.storage.postgres import OpsStore
from vayuflow.transform.base import SilverEngine
from vayuflow.transform.flags import HISTORY_HOURS
from vayuflow.transform.station_mapping import resolve_stations

log = get_logger(__name__)
LOOKBACK_SLACK = timedelta(hours=6)  # observed hours can precede target hours (lookback)


@dataclass
class SilverResult:
    run_id: str
    status: str
    counts: dict[str, dict[str, int]] = field(default_factory=dict)
    loaded: dict[str, int] = field(default_factory=dict)


def run_silver(
    *,
    conn: psycopg.Connection[Any],
    lake_root: str | Path,
    start: datetime,
    end: datetime,
    engine: SilverEngine,
    sources: list[str] | None = None,
    flow: str = "silver",
) -> SilverResult:
    srcs = sources or list(ALL_SOURCES)
    ops = OpsStore(conn)
    run_id = ops.start_run(
        flow, {"start": start.isoformat(), "end": end.isoformat(), "engine": engine.name,
               "sources": srcs}
    )  # fmt: skip
    log.info("silver.start", run_id=run_id, start=start.isoformat(), end=end.isoformat(),
             engine=engine.name)  # fmt: skip
    try:
        parsed = engine.parse(lake_root, srcs, start, end)

        existing = store.load_station_map(conn)
        changes = resolve_stations(engine.catalogue(parsed), existing)
        keys = {(r.source, r.source_station_id): r.station_key for r in existing}
        keys |= {(r.source, r.source_station_id): r.station_key for r in changes}

        history = store.load_history(conn, start - LOOKBACK_SLACK - timedelta(hours=HISTORY_HOURS),
                                     end)  # fmt: skip
        out = engine.finish(parsed, keys, history)
        balanced = {s: out.balanced(s) for s in out.counts}

        request_keys = sorted(
            set(pd.concat([out.readings["request_key"], out.weather["request_key"],
                           out.quarantine["request_key"]]).dropna())
        )  # fmt: skip
        problems = validate_batch(out.readings, out.weather)
        record_result(conn, run_id, CheckResult(
            "silver_batch_schema", "silver.readings_hourly", "critical", not problems,
            float(len(problems)), 0.0, details={"problems": problems[:50]},
        ))  # fmt: skip
        if problems:
            raise ValueError(f"silver batch failed its schema: {'; '.join(problems[:5])}")
        if not all(balanced.values()):
            # Rows went missing inside the job: load nothing, keep the evidence, fail the run.
            store.record_reconciliation(conn, run_id, start, end, out.counts, balanced)
            raise RuntimeError(
                "reconciliation unbalanced: " + ", ".join(s for s, ok in balanced.items() if not ok)
            )
        with conn.transaction():
            rekeyed = store.upsert_station_map(conn, changes)
            loaded = {
                "readings": store.load_readings(conn, out.readings, run_id),
                "weather": store.load_weather(conn, out.weather, run_id),
                "quarantine": store.replace_quarantine(conn, out.quarantine, request_keys, run_id),
                "station_map_changes": len(changes),
                "rekeyed_readings": rekeyed,
            }
            store.record_reconciliation(conn, run_id, start, end, out.counts, balanced)

        for s, c in sorted(out.counts.items()):
            log.info("silver.reconciliation", run_id=run_id, source=s, balanced=balanced[s], **c)
        status = "success"
        ops.finish_run(run_id, status, {"silver": {"counts": out.counts, "loaded": loaded}})
        log.info("silver.done", run_id=run_id, status=status, **loaded)
        return SilverResult(run_id, status, out.counts, loaded)
    except Exception as exc:
        ops.finish_run(run_id, "failed", {}, f"{type(exc).__name__}: {exc}"[:2000])
        log.exception("silver.failed", run_id=run_id)
        raise
