"""Silver loads: COPY into a temp table, then one INSERT ... ON CONFLICT per table.

COPY is ~10x faster than row-by-row inserts for backfills, and the staged upsert keeps the
load idempotent: re-running a window updates rows in place. ``ingested_at`` guards the
update, so reprocessing an old bronze partition never overwrites a newer reading.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd
import psycopg
from psycopg import sql

from vayuflow.transform.base import QUARANTINE_COLS, READING_COLS, WEATHER_COLS
from vayuflow.transform.station_mapping import MapRow

MAP_COLS = [
    "source", "source_station_id", "station_key", "source_name", "lat", "lon", "operator",
    "match_confidence", "match_reason", "candidate_station_key", "distance_m", "name_score",
]  # fmt: skip


def _records(df: pd.DataFrame, cols: list[str]) -> list[tuple[Any, ...]]:
    clean = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(r) for r in clean.itertuples(index=False, name=None)]


def _copy_upsert(
    conn: psycopg.Connection[Any],
    table: str,
    cols: list[str],
    rows: list[tuple[Any, ...]],
    key: list[str],
    *,
    newer_only: bool = True,
) -> int:
    if not rows:
        return 0
    schema, name = table.split(".")
    tbl = sql.Identifier(schema, name)
    ident = sql.SQL(", ").join(map(sql.Identifier, cols))
    conn.execute(
        sql.SQL("CREATE TEMP TABLE _stg (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(tbl)
    )
    with conn.cursor().copy(sql.SQL("COPY _stg ({}) FROM STDIN").format(ident)) as cp:
        for r in rows:
            cp.write_row(r)
    updates = sql.SQL(", ").join(
        sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in cols if c not in key
    )
    guard = (
        sql.SQL(" WHERE {}.ingested_at <= EXCLUDED.ingested_at").format(tbl)
        if newer_only
        else sql.SQL("")
    )
    stmt = sql.SQL(
        "INSERT INTO {t} ({c}) SELECT {c} FROM _stg ON CONFLICT ({k}) DO UPDATE SET {u}, "
        "loaded_at = now(){g}"
    ).format(t=tbl, c=ident, k=sql.SQL(", ").join(map(sql.Identifier, key)), u=updates, g=guard)
    n = conn.execute(stmt).rowcount
    conn.execute("DROP TABLE IF EXISTS _stg")
    return n


def load_readings(conn: psycopg.Connection[Any], df: pd.DataFrame, run_id: str) -> int:
    cols = [*READING_COLS, "run_id"]
    return _copy_upsert(
        conn, "silver.readings_hourly", cols, _records(df.assign(run_id=run_id), cols),
        ["station_key", "pollutant", "observed_hour", "source"],
    )  # fmt: skip


def load_weather(conn: psycopg.Connection[Any], df: pd.DataFrame, run_id: str) -> int:
    cols = [*WEATHER_COLS, "run_id"]
    return _copy_upsert(
        conn, "silver.weather_hourly", cols, _records(df.assign(run_id=run_id), cols),
        ["location_key", "observed_hour"],
    )  # fmt: skip


def replace_quarantine(
    conn: psycopg.Connection[Any], df: pd.DataFrame, request_keys: list[str], run_id: str
) -> int:
    """Partition-overwrite semantics: clear what this batch's bronze requests quarantined
    before, then insert. A record that passes after a rule fix leaves quarantine."""
    conn.execute(
        "DELETE FROM silver.quarantine_readings WHERE request_key = ANY(%s)", (request_keys,)
    )
    if df.empty:
        return 0
    cols = [*QUARANTINE_COLS, "run_id"]
    rows = _records(df.assign(run_id=run_id), cols)
    with conn.cursor().copy(
        sql.SQL("COPY silver.quarantine_readings ({}) FROM STDIN").format(
            sql.SQL(", ").join(map(sql.Identifier, cols))
        )
    ) as cp:
        for r in rows:
            cp.write_row(r)
    return len(rows)


def load_station_map(conn: psycopg.Connection[Any]) -> list[MapRow]:
    cur = conn.execute(
        sql.SQL("SELECT {} FROM silver.station_map").format(
            sql.SQL(", ").join(map(sql.Identifier, MAP_COLS))
        )
    )
    return [MapRow(*r) for r in cur.fetchall()]


def upsert_station_map(conn: psycopg.Connection[Any], rows: list[MapRow]) -> int:
    """Upsert map rows and re-key any silver readings whose station_key changed."""
    rekeyed = 0
    for r in rows:
        vals = [getattr(r, c) for c in MAP_COLS]
        conn.execute(
            sql.SQL(
                "INSERT INTO silver.station_map ({c}) VALUES ({v}) "
                "ON CONFLICT (source, source_station_id) DO UPDATE SET {u}, last_seen = now() "
                "WHERE silver.station_map.match_confidence <> 'manual'"
            ).format(
                c=sql.SQL(", ").join(map(sql.Identifier, MAP_COLS)),
                v=sql.SQL(", ").join(sql.Placeholder() * len(MAP_COLS)),
                u=sql.SQL(", ").join(
                    sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in MAP_COLS[2:]
                ),
            ),
            vals,
        )
        rekeyed += conn.execute(
            """UPDATE silver.readings_hourly SET station_key = %s, loaded_at = now()
                WHERE source = %s AND source_station_id = %s AND station_key <> %s""",
            (r.station_key, r.source, r.source_station_id, r.station_key),
        ).rowcount
    return rekeyed


def load_history(conn: psycopg.Connection[Any], start: datetime, end: datetime) -> pd.DataFrame:
    cur = conn.execute(
        """SELECT station_key, pollutant, source, observed_hour, value
             FROM silver.readings_hourly WHERE observed_hour >= %s AND observed_hour < %s""",
        (start, end),
    )
    return pd.DataFrame(
        cur.fetchall(), columns=["station_key", "pollutant", "source", "observed_hour", "value"]
    )


def record_reconciliation(
    conn: psycopg.Connection[Any],
    run_id: str,
    start: datetime,
    end: datetime,
    counts: dict[str, dict[str, int]],
    balanced: dict[str, bool],
) -> None:
    for source, c in counts.items():
        conn.execute(
            """INSERT INTO ops.reconciliation
                 (run_id, stage, source, window_start, window_end, bronze_rows, loaded,
                  quarantined, duplicates, reference_rows, balanced)
               VALUES (%s, 'silver', %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (run_id, source, start, end, c["bronze_rows"], c["loaded"], c["quarantined"],
             c["duplicates"], c["reference_rows"], balanced[source]),
        )  # fmt: skip
