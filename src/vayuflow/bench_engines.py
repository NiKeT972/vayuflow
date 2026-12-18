"""pandas vs Spark for the silver transform, on the real bronze lake.

Both engines get the same windows, station keys and history, in the same container with
the same CPU and memory limits. Only the engine's work is timed (parse + catalogue +
finish); the Postgres reads before it and the load after it are identical for both and
left out. Nothing is written to the warehouse.

Each engine runs in **its own process** (one ``--engines`` value per run): a Spark JVM
holding its heap would otherwise squeeze pandas, and the first attempt with both in one
3.5 GB container was OOM-killed at 180 days. Every window's timing and output are saved as
soon as it finishes, so a crash keeps the windows before it.

The outputs are then compared: same reconciliation counts, and the same readings, values
and flags row for row. A fast engine that gives different answers doesn't count.

    docker compose --profile spark run --rm spark bench-engines --engines pandas
    docker compose --profile spark run --rm spark bench-engines --engines spark
    docker compose --profile spark run --rm spark bench-engines --compare
"""

from __future__ import annotations

import gc
import json
import platform
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg

from vayuflow.ingest.registry import ALL_SOURCES
from vayuflow.logs import get_logger
from vayuflow.storage import silver as store
from vayuflow.transform.base import SilverEngine, SilverOutput
from vayuflow.transform.flags import HISTORY_HOURS
from vayuflow.transform.silver_job import LOOKBACK_SLACK
from vayuflow.transform.station_mapping import resolve_stations

log = get_logger(__name__)
KEY = ["station_key", "pollutant", "observed_hour", "source"]
RESULTS = "engines.json"


def _run(engine: SilverEngine, conn: psycopg.Connection[Any], lake_root: str,
         start: datetime, end: datetime) -> tuple[SilverOutput, float, float]:  # fmt: skip
    # The two Postgres reads are identical for both engines, so they sit outside the timers.
    existing = store.load_station_map(conn)
    history = store.load_history(conn, start - LOOKBACK_SLACK - timedelta(hours=HISTORY_HOURS),
                                 end)  # fmt: skip
    t0 = time.perf_counter()
    parsed = engine.parse(lake_root, list(ALL_SOURCES), start, end)
    changes = resolve_stations(engine.catalogue(parsed), existing)
    t1 = time.perf_counter()
    keys = {(r.source, r.source_station_id): r.station_key for r in existing}
    keys |= {(r.source, r.source_station_id): r.station_key for r in changes}
    out = engine.finish(parsed, keys, history)
    t2 = time.perf_counter()
    return out, t1 - t0, t2 - t1


def canon(df: pd.DataFrame) -> pd.DataFrame:
    """Plain strings, so dtype details (timestamp precision, object vs string columns)
    can't make equal data compare unequal."""
    d = df[[*KEY, "value", "flags"]].copy()
    d["observed_hour"] = pd.to_datetime(d["observed_hour"], utc=True).map(lambda t: t.isoformat())
    d["value"] = d["value"].astype(float).map(lambda v: f"{v:.6f}")
    d["flags"] = d["flags"].map(lambda f: ",".join(sorted(f or [])))
    for c in ("station_key", "pollutant", "source"):
        d[c] = d[c].astype(str)
    return d.astype(str).sort_values(KEY).reset_index(drop=True)


def summary(out: SilverOutput) -> dict[str, Any]:
    return {"counts": out.counts, "weather": len(out.weather), "quarantine": len(out.quarantine)}


def compare_saved(a: tuple[pd.DataFrame, dict[str, Any]],
                  b: tuple[pd.DataFrame, dict[str, Any]]) -> list[str]:  # fmt: skip
    """Differences between two engines' (canonical readings, summary); empty = agree."""
    (ra, sa), (rb, sb) = a, b
    problems: list[str] = []
    if sa["counts"] != sb["counts"]:
        problems.append(f"counts differ: {sa['counts']} vs {sb['counts']}")
    for name in ("weather", "quarantine"):
        if sa[name] != sb[name]:
            problems.append(f"{name}: {sa[name]} vs {sb[name]} rows")
    if len(ra) != len(rb):
        problems.append(f"readings: {len(ra)} vs {len(rb)} rows")
    elif not ra.equals(rb):
        diff = (ra != rb).any(axis=1)
        problems.append(f"readings: {int(diff.sum())} rows differ, "
                        f"e.g. {ra[diff].head(2).to_dict('records')}")  # fmt: skip
    return problems


def compare(a: SilverOutput, b: SilverOutput) -> list[str]:
    return compare_saved((canon(a.readings), summary(a)), (canon(b.readings), summary(b)))


def _load(path: Path) -> dict[str, Any]:
    if path.exists():
        return dict(json.loads(path.read_text(encoding="utf-8")))
    return {"timings": [], "agreement": {}}


def _save(result: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    (path.parent / "engines.md").write_text(to_markdown(result), encoding="utf-8")


def run(
    conn: psycopg.Connection[Any],
    lake_root: str,
    days: list[int],
    name: str,
    engine: SilverEngine,
    *,
    end: datetime,
    out_dir: str | Path,
    work_dir: str | Path,
    startup_s: float | None = None,
) -> dict[str, Any]:
    """Time one engine over each window; save timings and outputs after every window."""
    path = Path(out_dir) / RESULTS
    work = Path(work_dir) / name
    work.mkdir(parents=True, exist_ok=True)
    result = _load(path)
    result.update(
        window_end=end.isoformat(),
        host={"machine": platform.machine(), "python": platform.python_version()},
    )
    if startup_s is not None:
        result[f"{name}_startup_s"] = startup_s
    _run(engine, conn, lake_root, end - timedelta(hours=1), end)  # warm-up, not recorded
    for d in sorted(days):
        gc.collect()
        out, parse_s, finish_s = _run(engine, conn, lake_root, end - timedelta(days=d), end)
        rows = sum(c["bronze_rows"] for c in out.counts.values())
        t = {"engine": name, "days": d, "bronze_rows": rows, "readings": len(out.readings),
             "parse_s": round(parse_s, 2), "finish_s": round(finish_s, 2),
             "total_s": round(parse_s + finish_s, 2),
             "measured_at": datetime.now().astimezone().isoformat(timespec="seconds")}  # fmt: skip
        result["timings"] = [x for x in result["timings"]
                             if (x["engine"], x["days"]) != (name, d)] + [t]  # fmt: skip
        canon(out.readings).to_parquet(work / f"{d}.parquet")
        (work / f"{d}.json").write_text(json.dumps(summary(out)), encoding="utf-8")
        del out
        _save(result, path)
        log.info("bench_engines.window", **t)
    return result


def compare_runs(out_dir: str | Path, work_dir: str | Path) -> dict[str, Any]:
    path = Path(out_dir) / RESULTS
    result = _load(path)
    work = Path(work_dir)
    for d in sorted({t["days"] for t in result["timings"]}):
        files = [work / e / f"{d}.parquet" for e in ("pandas", "spark")]
        if not all(f.exists() for f in files):
            continue
        a, b = ((pd.read_parquet(f), json.loads(f.with_suffix(".json").read_text())) for f in files)
        result["agreement"][str(d)] = compare_saved(a, b)
        log.info("bench_engines.agreement", days=d, agree=not result["agreement"][str(d)],
                 problems=result["agreement"][str(d)][:3])  # fmt: skip
    _save(result, path)
    return result


def to_markdown(result: dict[str, Any]) -> str:
    by: dict[tuple[int, str], dict[str, Any]] = {(t["days"], t["engine"]): t
                                                 for t in result["timings"]}  # fmt: skip
    lines = [
        "| Window | Bronze rows | pandas (s) | Spark (s) | Spark / pandas | Same output |",
        "|---|---:|---:|---:|---:|---|",
    ]
    for d in sorted({k[0] for k in by}):
        p, s = by.get((d, "pandas")), by.get((d, "spark"))
        rows = (p or s or {}).get("bronze_rows", 0)
        ps = f"{p['total_s']:.1f}" if p else "did not finish"
        ss = f"{s['total_s']:.1f}" if s else "did not finish"
        ratio = f"{s['total_s'] / max(p['total_s'], 0.01):.2f}x" if p and s else "-"
        agree = result.get("agreement", {}).get(str(d))
        same = "yes" if agree == [] else "NO" if agree else "-"
        lines.append(f"| {d} d | {rows:,} | {ps} | {ss} | {ratio} | {same} |")
    if result.get("spark_startup_s") is not None:
        lines.append(f"\nSpark session start-up, paid once per process: "
                     f"{result['spark_startup_s']:.1f} s (not in the table).")  # fmt: skip
    return "\n".join(lines) + "\n"
