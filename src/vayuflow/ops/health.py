"""Alert rules evaluated after each hourly run."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import psycopg

from vayuflow.ops.alerts import Alerter
from vayuflow.quality.checks import CheckResult

SOURCE_DOWN_HOURS = 3  # spec: alert when a source is down for more than 2 consecutive hours


def sources_down(
    conn: psycopg.Connection[Any], sources: list[str], hours: int = SOURCE_DOWN_HOURS
) -> list[str]:
    """Sources whose last ``hours`` distinct target hours all failed."""
    down = []
    for s in sources:
        rows = conn.execute(
            """SELECT bool_or(ok) FROM ops.source_health WHERE source = %s
               GROUP BY target_hour ORDER BY target_hour DESC LIMIT %s""",
            (s, hours),
        ).fetchall()
        if len(rows) == hours and not any(r[0] for r in rows):
            down.append(s)
    return down


def evaluate(
    conn: psycopg.Connection[Any],
    alerter: Alerter,
    *,
    run_id: str,
    sources: list[str],
    failed_sources: list[str],
    dq: list[CheckResult],
) -> list[str]:
    """Raise every alert this run warrants. Returns the alert keys raised."""
    raised: list[str] = []

    def fire(key: str, sev: str, text: str, cooldown: timedelta | None = None) -> None:
        alerter.send(key, sev, text, run_id=run_id, cooldown=cooldown)
        raised.append(key)

    if failed_sources:
        fire(f"partial:{','.join(sorted(failed_sources))}", "warn",
             f"run partial: {', '.join(failed_sources)} failed; other sources loaded.")  # fmt: skip
    for s in sources_down(conn, sources):
        fire(f"source_down:{s}", "critical",
             f"{s} has been down for {SOURCE_DOWN_HOURS}+ consecutive hours.",
             cooldown=timedelta(hours=6))  # fmt: skip
    fresh = [r for r in dq if r.name.startswith("freshness_") and not r.passed]
    for r in fresh:
        age = "unknown" if r.observed is None else f"{r.observed:.1f} h"
        fire(f"freshness:{r.name}", "critical",
             f"freshness breach: {r.name.removeprefix('freshness_')} latest reading is {age} "
             f"old (limit {r.threshold:g} h).")  # fmt: skip
    crit = [r for r in dq if r.critical_failure and r not in fresh]
    if crit:
        names = ", ".join(f"{r.name}={r.observed}" for r in crit)
        fire("dq_critical:" + ",".join(sorted(r.name for r in crit)), "critical",
             f"DQ critical failure: {names}")  # fmt: skip
    return raised
