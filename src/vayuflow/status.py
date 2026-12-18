"""Export a public status snapshot (status-page/public/status.json) for the static page.

The page on Vercel never touches the database: the pipeline writes this JSON after each run
and `make status-deploy` publishes it. Only aggregates and pipeline metadata go out: no
credentials, hostnames, run parameters or raw error text.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

from vayuflow.logs import get_logger

log = get_logger(__name__)

OUT_PATH = Path(__file__).resolve().parents[2] / "status-page" / "public" / "status.json"

STATIONS_SQL = """
SELECT station_key, station_name, area, lat, lon, observed_hour, aqi, aqi_category,
       prominent_pollutant, pollutants_available,
       observed_hour < max(observed_hour) OVER () - interval '6 hours' AS is_stale
FROM marts.mv_status_latest_aqi
ORDER BY is_stale, aqi DESC NULLS LAST, station_key"""

CITY_SQL = """
SELECT observed_hour, city_aqi, city_aqi_category, max_station_aqi, stations_reporting
FROM marts.agg_city_aqi_hourly
WHERE observed_hour > (SELECT max(observed_hour) FROM marts.agg_city_aqi_hourly)
                      - interval '72 hours'
ORDER BY observed_hour"""

RUNS_SQL = """
SELECT flow, started_at, ended_at, status,
       extract(epoch FROM ended_at - started_at)::int AS seconds
FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 24"""

SOURCES_SQL = """
SELECT source,
       max(checked_at) AS last_checked,
       max(checked_at) FILTER (WHERE ok) AS last_ok,
       round(100.0 * avg(ok::int), 1) AS success_pct_24h,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms) AS median_latency_ms
FROM ops.source_health WHERE checked_at > now() - interval '24 hours'
GROUP BY source ORDER BY source"""

DQ_SQL = """
SELECT check_name, table_name, severity, passed, observed_value, threshold
FROM ops.dq_results
WHERE run_id = (SELECT run_id FROM ops.dq_results ORDER BY checked_at DESC LIMIT 1)
ORDER BY passed, severity DESC, check_name"""

TOTALS_SQL = """
SELECT (SELECT count(*) FROM silver.readings_hourly) AS silver_readings,
       (SELECT count(*) FROM silver.quarantine_readings) AS quarantined,
       (SELECT min(observed_hour) FROM silver.readings_hourly) AS history_from,
       (SELECT max(observed_hour) FROM silver.readings_hourly) AS history_to"""


def _jsonable(v: Any) -> Any:
    if isinstance(v, datetime):
        return v.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(v, Decimal):
        return float(v)
    return v


def _rows(conn: psycopg.Connection[Any], sql: str) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql)  # type: ignore[arg-type]  # constant SQL, no user input
        return [{k: _jsonable(v) for k, v in r.items()} for r in cur.fetchall()]


def build_status(conn: psycopg.Connection[Any], now: datetime | None = None) -> dict[str, Any]:
    return {
        "generated_at": _jsonable(now or datetime.now(UTC)),
        "stations": _rows(conn, STATIONS_SQL),
        "city_72h": _rows(conn, CITY_SQL),
        "runs": _rows(conn, RUNS_SQL),
        "sources": _rows(conn, SOURCES_SQL),
        "dq": _rows(conn, DQ_SQL),
        "totals": _rows(conn, TOTALS_SQL)[0],
    }


def export_status(conn: psycopg.Connection[Any], out: Path = OUT_PATH) -> Path:
    status = build_status(conn)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(json.dumps(status, indent=1), encoding="utf-8")
    tmp.replace(out)  # atomic: the page never sees a half-written file
    log.info("status.exported", path=str(out), stations=len(status["stations"]))
    return out


def deploy(token: str, site_dir: Path = OUT_PATH.parents[1]) -> bool:
    """Publish status-page/ to Vercel (production). The token goes in the child's env and
    on its argv only; it is never logged. Returns False instead of raising."""
    npx = shutil.which("npx")
    if not npx:
        log.warning("status.deploy_skipped", reason="npx not found (install Node.js)")
        return False
    try:
        proc = subprocess.run(  # noqa: S603  # fixed argv, no shell
            [npx, "--yes", "vercel@latest", "deploy", "--prod", "--yes", "--token", token],
            cwd=site_dir, env={**os.environ, "VERCEL_TOKEN": token},
            capture_output=True, text=True, timeout=300, check=False,
        )  # fmt: skip
    except (OSError, subprocess.TimeoutExpired) as exc:
        log.warning("status.deploy_failed", error=type(exc).__name__)
        return False
    if proc.returncode != 0:
        tail = proc.stderr.replace(token, "***")[-400:]
        log.warning("status.deploy_failed", returncode=proc.returncode, stderr=tail)
        return False
    m = re.search(r"https://[\w.-]+\.vercel\.app", proc.stdout + proc.stderr)
    url = m.group(0) if m else None
    log.info("status.deployed", url=url)
    return True
