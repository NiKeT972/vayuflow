"""Phase 5 benchmark: time a fixed workload, capture its query plans, compare two runs.

    vayuflow bench --label baseline            # 7 timed runs per query + EXPLAIN ANALYZE
    vayuflow bench --label tuned --dbt         # ... plus the hourly dbt build path
    vayuflow bench-compare baseline tuned      # markdown table -> stdout

The workload lives in ``sql/bench/*.sql`` (one query per file, first comment line = what it
is). Parameters are pinned to the data, not the wall clock (``as_of`` = newest silver hour,
``station`` = the station with the most rows), so two runs on the same data are comparable.

Results go to ``docs/perf/<label>.json``: per query the median/p95 client-side latency and,
from one ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)``, server execution time, buffers and the
scan nodes used, plus table sizes. Timings are warm-cache medians; the first run is a
discarded warm-up.
"""

from __future__ import annotations

import json
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg

from vayuflow.logs import get_logger

log = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
BENCH_DIR = ROOT / "sql" / "bench"
PERF_DIR = ROOT / "docs" / "perf"
TABLES = (
    "silver.readings_hourly",
    "marts.fact_readings_hourly",
    "intermediate.int_station_aqi_hourly",
    "marts.agg_station_aqi_daily",
)
# The hourly path: what `dbt build` must redo after each hour's silver load.
DBT_HOURLY_SELECT = ["run", "--select", "fact_readings_hourly", "int_station_aqi_hourly+"]


def workload() -> list[tuple[str, str, str]]:
    """[(name, description, sql)] from sql/bench, in file order."""
    out = []
    for f in sorted(BENCH_DIR.glob("*.sql")):
        text = f.read_text(encoding="utf-8")
        first = text.splitlines()[0] if text else ""
        out.append((f.stem, first.lstrip("- ").strip(), text))
    return out


def pinned_params(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    as_of, station = conn.execute(
        """SELECT (SELECT max(observed_hour) FROM silver.readings_hourly),
                  (SELECT station_key FROM silver.readings_hourly
                    GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT 1)"""
    ).fetchone() or (None, None)
    return {"as_of": as_of, "station": station}


def _walk(node: dict[str, Any]) -> list[dict[str, Any]]:
    out = [node]
    for child in node.get("Plans", []):
        out.extend(_walk(child))
    return out


def plan_summary(plan: dict[str, Any]) -> dict[str, Any]:
    root = plan["Plan"]
    nodes = _walk(root)
    scans = sorted(
        {
            n["Node Type"]
            + (f" on {n['Relation Name']}" if n.get("Relation Name") else "")
            + (f" ({n['Index Name']})" if n.get("Index Name") else "")
            for n in nodes
            if "Scan" in n["Node Type"]
        }
    )
    return {
        "execution_ms": round(plan.get("Execution Time", 0.0), 2),
        "planning_ms": round(plan.get("Planning Time", 0.0), 2),
        "rows": root.get("Actual Rows"),
        "shared_hit": root.get("Shared Hit Blocks", 0),
        "shared_read": root.get("Shared Read Blocks", 0),
        "scans": scans,
        "partitions_scanned": sum(
            1 for n in nodes if "Scan" in n["Node Type"] and n.get("Relation Name")
        ),
    }


def time_query(
    conn: psycopg.Connection[Any], sql: str, params: dict[str, Any], repeats: int
) -> dict[str, Any]:
    conn.execute(sql, params).fetchall()  # warm-up, discarded
    samples = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        conn.execute(sql, params).fetchall()
        samples.append((time.perf_counter() - t0) * 1000)
    explain = conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params).fetchone()
    plan = explain[0][0] if explain else {}
    samples.sort()
    return {
        "median_ms": round(statistics.median(samples), 2),
        "p95_ms": round(samples[max(0, int(len(samples) * 0.95) - 1)], 2),
        "samples_ms": [round(s, 2) for s in samples],
        "plan": plan_summary(plan) if plan else None,
    }


def table_sizes(conn: psycopg.Connection[Any]) -> dict[str, dict[str, Any]]:
    out = {}
    for t in TABLES:
        if conn.execute("SELECT to_regclass(%s)", (t,)).fetchone()[0] is None:  # type: ignore[index]
            continue
        rows, total = conn.execute(
            f"SELECT count(*), pg_total_relation_size('{t}') FROM {t}"  # noqa: S608 - fixed list
        ).fetchone()  # type: ignore[misc]
        out[t] = {"rows": rows, "total_mb": round(total / 1_048_576, 1)}
    return out


def run_bench(
    dsn: str, label: str, repeats: int = 7, dbt_env: dict[str, str] | None = None
) -> Path:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("ANALYZE")  # same statistics state for every run
        params = pinned_params(conn)
        log.info("bench.start", label=label, **{k: str(v) for k, v in params.items()})
        result: dict[str, Any] = {
            "label": label,
            "taken_at": datetime.now(UTC).isoformat(),
            "params": {k: str(v) for k, v in params.items()},
            "server": conn.execute("SHOW server_version").fetchone()[0],  # type: ignore[index]
            "tables": table_sizes(conn),
            "queries": {},
        }
        for name, desc, sql in workload():
            r = time_query(conn, sql, params, repeats)
            r["description"] = desc
            result["queries"][name] = r
            log.info("bench.query", name=name, median_ms=r["median_ms"])

    if dbt_env is not None:
        from vayuflow.transform.dbt_runner import run_dbt

        t0 = time.perf_counter()
        ok = run_dbt(DBT_HOURLY_SELECT, dbt_env)
        result["dbt_hourly_path"] = {
            "select": " ".join(DBT_HOURLY_SELECT),
            "seconds": round(time.perf_counter() - t0, 1),
            "ok": ok,
            "models": _model_seconds(),
        }
        log.info("bench.dbt", **result["dbt_hourly_path"])

    PERF_DIR.mkdir(parents=True, exist_ok=True)
    out = PERF_DIR / f"{label}.json"
    out.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    return out


def compare(a_label: str, b_label: str) -> str:
    a = json.loads((PERF_DIR / f"{a_label}.json").read_text(encoding="utf-8"))
    b = json.loads((PERF_DIR / f"{b_label}.json").read_text(encoding="utf-8"))
    lines = [
        f"| query | {a_label} median ms | {b_label} median ms | speed-up | "
        f"buffers {a_label} -> {b_label} |",
        "|---|---:|---:|---:|---|",
    ]
    for name, qa in a["queries"].items():
        qb = b["queries"].get(name)
        if not qb:
            continue
        speed = qa["median_ms"] / qb["median_ms"] if qb["median_ms"] else float("inf")
        bufs = f"{_bufs(qa['plan'])} -> {_bufs(qb['plan'])}" if qa["plan"] and qb["plan"] else ""
        lines.append(f"| {name} | {qa['median_ms']} | {qb['median_ms']} | {speed:.1f}x | {bufs} |")
    if "dbt_hourly_path" in a and "dbt_hourly_path" in b:
        da, db = a["dbt_hourly_path"]["seconds"], b["dbt_hourly_path"]["seconds"]
        lines.append(
            f"| dbt hourly path, wall incl. start-up (s) | {da} | {db} | {da / db:.1f}x | |"
        )
        ma = a["dbt_hourly_path"].get("models", {})
        mb = b["dbt_hourly_path"].get("models", {})
        for m in sorted(ma, key=lambda m: -ma[m]):
            if mb.get(m):
                lines.append(f"| dbt model {m} (s) | {ma[m]} | {mb[m]} | {ma[m] / mb[m]:.1f}x | |")
        if ma and mb:
            sa, sb = round(sum(ma.values()), 1), round(sum(mb.values()), 1)
            lines.append(f"| dbt models, total (s) | {sa} | {sb} | {sa / sb:.1f}x | |")
    return "\n".join(lines)


def _model_seconds() -> dict[str, float]:
    """Per-model execution seconds from dbt's run_results.json (excludes dbt start-up)."""
    from vayuflow.transform.dbt_runner import PROJECT_DIR

    path = PROJECT_DIR / "target" / "run_results.json"
    if not path.exists():
        return {}
    results = json.loads(path.read_text(encoding="utf-8"))["results"]
    return {r["unique_id"].split(".")[-1]: round(r["execution_time"], 1) for r in results}


def _bufs(p: dict[str, Any]) -> int:
    return int(p["shared_hit"]) + int(p["shared_read"])
