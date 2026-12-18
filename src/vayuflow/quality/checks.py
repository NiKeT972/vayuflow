"""Dataset-level data-quality checks, recorded in ops.dq_results.

Three layers of DQ in VayuFlow:
1. row rules in silver (conform.py): bad rows quarantined, soft problems flagged;
2. a pandera schema on each silver batch before it is loaded (quality/schemas.py);
3. these SQL checks over silver and marts after each run: freshness, completeness,
   row-count anomaly, referential integrity, flag rates. dbt tests cover model contracts.

Each check is one SQL statement returning one number (``observed``), compared with a
threshold. A check that errors (e.g. a mart not built yet) is recorded as failed with the
error, never raised: DQ must report, not crash the pipeline.

Why not Great Expectations: GE 1.x needs a data context, stores and ~100 transitive
dependencies to express about a dozen SQL assertions and a DataFrame schema. pandera covers
the DataFrame side in one light dependency; the SQL side is clearer as plain SQL.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from vayuflow.logs import get_logger
from vayuflow.transform.conform import MAX_PLAUSIBLE

log = get_logger(__name__)

FRESHNESS_MAX_HOURS = 3.0
COMPLETENESS_MIN_PCT = 75.0
ROWCOUNT_BAND = (0.5, 1.5)


@dataclass(frozen=True)
class Check:
    name: str
    table: str
    severity: str  # 'critical' fails the run's DQ gate and alerts; 'warn' is recorded
    sql: str  # returns one row, one numeric column; NULL means "not enough data: skip"
    op: str  # '<=', '>=', 'between'
    threshold: float
    threshold_hi: float | None = None
    description: str = ""

    def passes(self, observed: float) -> bool:
        if self.op == "<=":
            return observed <= self.threshold
        if self.op == ">=":
            return observed >= self.threshold
        assert self.threshold_hi is not None
        return self.threshold <= observed <= self.threshold_hi


@dataclass
class CheckResult:
    name: str
    table: str
    severity: str
    passed: bool
    observed: float | None
    threshold: float
    threshold_hi: float | None = None
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def critical_failure(self) -> bool:
        return not self.passed and self.severity == "critical"


_MAX_VALUES = ", ".join(f"('{p}', {v})" for p, v in MAX_PLAUSIBLE.items())
_LAST_24H = "observed_hour > %(as_of)s - interval '24 hours' AND observed_hour <= %(as_of)s"
# CPCB rows are smoothed 24 h sub-indices: flat runs are normal there, so stuck/spike rates
# are measured on concentrations only.
_CONC = "unit <> 'aqi_subindex'"


def freshness_check(source: str) -> Check:
    from vayuflow.ingest.registry import ALL_SOURCES

    if source not in ALL_SOURCES:
        raise ValueError(f"unknown source {source!r}")
    table = "silver.weather_hourly" if source == "open_meteo" else "silver.readings_hourly"
    where = "" if source == "open_meteo" else f"WHERE source = '{source}'"
    return Check(
        f"freshness_{source}", table, "critical",
        f"SELECT extract(epoch FROM %(as_of)s - max(observed_hour)) / 3600 FROM {table} {where}",
        "<=", FRESHNESS_MAX_HOURS,
        description=f"hours since the latest {source} reading (spec: < 3 h)",
    )  # fmt: skip


SILVER_CHECKS: tuple[Check, ...] = (
    Check(
        "value_range", "silver.readings_hourly", "critical",
        f"""SELECT count(*) FROM silver.readings_hourly r
            JOIN (VALUES {_MAX_VALUES}) AS m(pollutant, max_v) USING (pollutant)
            WHERE r.value < 0
               OR r.value > CASE WHEN r.unit = 'aqi_subindex' THEN 500 ELSE m.max_v END""",
        "<=", 0, description="readings outside physical limits that escaped quarantine",
    ),
    Check(
        "completeness_station_hours", "silver.readings_hourly", "warn",
        # Per source, over the 24 settled hours before its newest hour (the newest 2 are
        # still filling in): of stations seen in the last 48 h, how many reported in each
        # hour the source delivered. Anchoring on the source's own newest hour and counting
        # only delivered hours keeps this about station dropouts; a stale or silent source
        # is freshness's and source_health's job (they used to double-count here, and CPCB,
        # which has no history API, read as permanently missing after every backfill).
        """WITH latest AS (
                SELECT source, max(observed_hour) AS last_h FROM silver.readings_hourly
                WHERE observed_hour <= %(as_of)s GROUP BY source),
            win AS (
                SELECT r.source, r.station_key, r.observed_hour
                FROM silver.readings_hourly AS r JOIN latest AS l USING (source)
                WHERE r.observed_hour > l.last_h - interval '26 hours'
                  AND r.observed_hour <= l.last_h - interval '2 hours'),
            active AS (
                SELECT DISTINCT r.source, r.station_key
                FROM silver.readings_hourly AS r JOIN latest AS l USING (source)
                WHERE r.observed_hour > l.last_h - interval '48 hours'
                  AND r.observed_hour <= l.last_h),
            hours AS (SELECT source, count(DISTINCT observed_hour) AS h FROM win GROUP BY source),
            present AS (
                SELECT w.source, count(DISTINCT (w.station_key, w.observed_hour)) AS n
                FROM win AS w JOIN active AS a USING (source, station_key) GROUP BY w.source),
            expected AS (
                SELECT a.source, count(*) * max(h.h) AS e
                FROM active AS a JOIN hours AS h USING (source) GROUP BY a.source)
            SELECT 100.0 * sum(p.n) / nullif(sum(e.e), 0)
            FROM expected AS e JOIN present AS p USING (source)""",
        ">=", COMPLETENESS_MIN_PCT,
        description="% of active stations (seen in 48 h) reporting in each delivered hour "
                    "of the 24 settled hours before each source's newest hour",
    ),
    Check(
        "row_count_anomaly", "silver.readings_hourly", "warn",
        f"""WITH today AS (SELECT count(*)::numeric AS n FROM silver.readings_hourly
                           WHERE {_LAST_24H}),
            prior AS (
                SELECT avg(n) AS avg_n FROM (
                    SELECT date_trunc('day', observed_hour) AS d, count(*) AS n
                    FROM silver.readings_hourly
                    WHERE observed_hour > %(as_of)s - interval '8 days'
                      AND observed_hour <= %(as_of)s - interval '24 hours'
                    GROUP BY 1) AS x)
            SELECT (SELECT n FROM today) / nullif((SELECT avg_n FROM prior), 0)""",
        "between", ROWCOUNT_BAND[0], ROWCOUNT_BAND[1],
        description="rows in the last 24 h / daily average of the prior 7 days",
    ),
    Check(
        "stuck_rate_pct", "silver.readings_hourly", "warn",
        f"""SELECT 100.0 * count(*) FILTER (WHERE 'stuck' = ANY(flags)) / nullif(count(*), 0)
            FROM silver.readings_hourly WHERE {_LAST_24H} AND {_CONC}""",
        "<=", 10.0, description="% of last-24h readings flagged stuck",
    ),
    Check(
        "spike_rate_pct", "silver.readings_hourly", "warn",
        f"""SELECT 100.0 * count(*) FILTER (WHERE 'spike' = ANY(flags)) / nullif(count(*), 0)
            FROM silver.readings_hourly WHERE {_LAST_24H} AND {_CONC}""",
        "<=", 5.0, description="% of last-24h readings flagged spike",
    ),
    Check(
        "quarantine_rate_pct", "silver.quarantine_readings", "warn",
        """SELECT 100.0 * q.n / nullif(q.n + r.n, 0) FROM
             (SELECT count(*) AS n FROM silver.quarantine_readings
              WHERE quarantined_at > %(as_of)s - interval '24 hours') AS q,
             (SELECT count(*) AS n FROM silver.readings_hourly
              WHERE loaded_at > %(as_of)s - interval '24 hours') AS r""",
        "<=", 20.0, description="% of records quarantined in the last 24 h",
    ),
    Check(
        "reconciliation_unbalanced", "ops.reconciliation", "critical",
        """SELECT count(*) FROM ops.reconciliation
           WHERE NOT balanced AND recorded_at > %(as_of)s - interval '24 hours'""",
        "<=", 0, description="silver runs whose row counts didn't reconcile",
    ),
    Check(
        "schema_drift_fields", "ops.schema_drift", "warn",
        """SELECT count(*) FROM ops.schema_drift
           WHERE last_seen > %(as_of)s - interval '24 hours'""",
        "<=", 0, description="raw payload fields added/missing vs the contract",
    ),
)  # fmt: skip

MART_CHECKS: tuple[Check, ...] = (
    Check(
        "fact_not_null_keys", "marts.fact_readings_hourly", "critical",
        """SELECT count(*) FROM marts.fact_readings_hourly
           WHERE station_sk IS NULL OR time_key IS NULL OR pollutant IS NULL""",
        "<=", 0, description="fact rows missing a dimension key",
    ),
    Check(
        "fact_ri_station", "marts.fact_readings_hourly", "critical",
        """SELECT count(*) FROM marts.fact_readings_hourly f
           LEFT JOIN marts.dim_station d USING (station_sk) WHERE d.station_sk IS NULL""",
        "<=", 0, description="fact rows whose station_sk is not in dim_station",
    ),
    Check(
        "fact_ri_time", "marts.fact_readings_hourly", "critical",
        """SELECT (SELECT count(*) FROM marts.fact_readings_hourly f
                   LEFT JOIN marts.dim_time t USING (time_key) WHERE t.time_key IS NULL)
                + (SELECT count(*) FROM marts.fact_weather_hourly f
                   LEFT JOIN marts.dim_time t USING (time_key) WHERE t.time_key IS NULL)""",
        "<=", 0, description="fact rows whose hour is not in dim_time",
    ),
    Check(
        "silver_vs_fact_rows", "marts.fact_readings_hourly", "critical",
        """SELECT abs((SELECT count(*) FROM silver.readings_hourly)
                    - (SELECT count(*) FROM marts.fact_readings_hourly))""",
        "<=", 0, description="the incremental fact must mirror silver exactly",
    ),
    Check(
        "aqi_vs_cpcb_published", "marts.fact_aqi_crosscheck", "warn",
        """SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY abs_diff)
             FROM marts.fact_aqi_crosscheck
            WHERE observed_hour > %(as_of)s - interval '48 hours'""",
        "<=", 25.0,
        description="median |our AQI - CPCB's published AQI| over 48 h (NULL = no overlap)",
    ),
)  # fmt: skip


def default_checks(sources: Iterable[str], *, freshness: bool = True) -> list[Check]:
    checks = list(SILVER_CHECKS) + list(MART_CHECKS)
    if freshness:  # meaningless for a backfill of old dates
        checks += [freshness_check(s) for s in sources]
    return checks


def record_result(conn: psycopg.Connection[Any], run_id: str | None, r: CheckResult) -> None:
    conn.execute(
        """INSERT INTO ops.dq_results (run_id, check_name, table_name, severity, passed,
                                       observed_value, threshold, threshold_hi, details)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (run_id, r.name, r.table, r.severity, r.passed, r.observed, r.threshold,
         r.threshold_hi, Jsonb(r.details)),
    )  # fmt: skip


def run_checks(
    conn: psycopg.Connection[Any],
    checks: Iterable[Check],
    *,
    run_id: str | None,
    as_of: datetime,
) -> list[CheckResult]:
    results: list[CheckResult] = []
    for c in checks:
        details: dict[str, Any] = {"description": c.description}
        try:
            with conn.transaction():  # a failing check must not poison the next one
                row = conn.execute(c.sql, {"as_of": as_of}).fetchone()  # type: ignore[arg-type]
            observed = None if row is None or row[0] is None else float(row[0])
            if observed is None:
                passed, details["skipped"] = True, "not enough data"
            else:
                passed = c.passes(observed)
        except psycopg.Error as exc:
            observed, passed = None, False
            details["error"] = f"{type(exc).__name__}: {exc}"[:500]
        r = CheckResult(c.name, c.table, c.severity, passed, observed, c.threshold,
                        c.threshold_hi, details)  # fmt: skip
        record_result(conn, run_id, r)
        results.append(r)
        if not passed:
            log.warning("dq.check_failed", check=c.name, severity=c.severity,
                        observed=observed, threshold=c.threshold, **details)  # fmt: skip
    log.info(
        "dq.done", run_id=run_id, checks=len(results),
        failed=[r.name for r in results if not r.passed],
        critical=[r.name for r in results if r.critical_failure],
    )  # fmt: skip
    return results
