"""pandas silver engine: the default, and the fallback when Spark isn't installed.

Same contract as :mod:`vayuflow.transform.silver_spark`; both use the row-level rules in
:mod:`conform` and the thresholds in :mod:`flags`.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from vayuflow.storage.lake import BRONZE_SCHEMA
from vayuflow.transform.base import (
    QUARANTINE_COLS,
    READING_COLS,
    WEATHER_COLS,
    SilverOutput,
    bronze_files,
    count_by_source,
)
from vayuflow.transform.conform import PARSED_FIELDS, parse_bronze_record
from vayuflow.transform.flags import add_series_flags
from vayuflow.transform.station_mapping import Station

READING_KEY = ["station_key", "pollutant", "observed_hour", "source"]
WEATHER_KEY = ["location_key", "observed_hour"]
LATEST_FIRST = ["_ingested_at", "_request_key", "_record_index"]


def read_bronze(files: list[Path]) -> pd.DataFrame:
    if not files:
        return pd.DataFrame(columns=BRONZE_SCHEMA.names)
    tables = []
    for f in files:
        t = pq.read_table(f)
        if "_params" not in t.column_names:  # files written before Phase 2
            t = t.append_column("_params", pa.nulls(t.num_rows, pa.string()))
        tables.append(t.select(BRONZE_SCHEMA.names))
    return pa.concat_tables(tables).to_pandas()


class PandasEngine:
    name = "pandas"

    def parse(self, lake_root: str | Path, sources: list[str], start: datetime, end: datetime
              ) -> pd.DataFrame:  # fmt: skip
        raw = read_bronze(bronze_files(lake_root, sources, start, end))
        parsed = [
            parse_bronze_record(s, e, p, prm)
            for s, e, p, prm in zip(
                raw["_source"], raw["_entity"], raw["payload"], raw["_params"], strict=True
            )
        ]
        df = pd.DataFrame(parsed, columns=list(PARSED_FIELDS))
        return pd.concat([raw.reset_index(drop=True), df], axis=1)

    def catalogue(self, parsed: pd.DataFrame) -> list[Station]:
        cat = parsed[
            ((parsed["kind"] == "reference") | (parsed["_source"] == "cpcb"))
            & parsed["source_station_id"].notna()
        ]
        cat = cat.sort_values("_ingested_at").drop_duplicates(
            ["_source", "source_station_id"], keep="last"
        )
        return [
            Station(r["_source"], r["source_station_id"],
                    r["station_name"] or r["source_station_id"],
                    None if pd.isna(r["lat"]) else r["lat"],
                    None if pd.isna(r["lon"]) else r["lon"],
                    _ts(r["last_seen"]))
            for r in cat.to_dict("records")
        ]  # fmt: skip

    def finish(
        self,
        parsed: pd.DataFrame,
        station_keys: dict[tuple[str, str], str],
        history: pd.DataFrame | None,
    ) -> SilverOutput:
        df = parsed[parsed["kind"] != "reference"].copy()
        reading = df["kind"] == "reading"
        df["station_key"] = [
            station_keys.get((s, i)) if k == "reading" else None
            for s, i, k in zip(df["_source"], df["source_station_id"], df["kind"], strict=True)
        ]
        unmapped = reading & df["station_key"].isna() & (df["reasons"].map(len) == 0)
        df.loc[unmapped, "reasons"] = df.loc[unmapped, "reasons"].map(
            lambda r: [*r, "unmapped_station"]
        )
        bad = df["reasons"].map(len) > 0
        quarantine = df[bad]
        good = df[~bad].sort_values(LATEST_FIRST, ascending=False, kind="mergesort")

        good = good.rename(columns={"_source": "source", "_request_key": "request_key",
                                    "_ingested_at": "ingested_at"})  # fmt: skip
        r = good[good["kind"] == "reading"]
        readings = r.drop_duplicates(READING_KEY, keep="first")
        w = good[good["kind"] == "weather"]
        weather = w.drop_duplicates(WEATHER_KEY, keep="first")
        dupes = pd.concat([r.drop(readings.index), w.drop(weather.index)])

        readings = add_series_flags(readings.reset_index(drop=True), history)
        q = quarantine.rename(columns={"_source": "source", "_request_key": "request_key",
                                       "_record_index": "record_index", "_entity": "entity",
                                       "payload": "raw"})  # fmt: skip
        counts = count_by_source(
            bronze=df["_source"],
            loaded=pd.concat([readings["source"], weather["source"]]),
            quarantined=q["source"],
            duplicates=dupes["source"],
            reference=parsed.loc[parsed["kind"] == "reference", "_source"],
        )
        return SilverOutput(
            readings=readings[READING_COLS].reset_index(drop=True),
            weather=weather[WEATHER_COLS].reset_index(drop=True),
            quarantine=q[QUARANTINE_COLS].reset_index(drop=True),
            counts=counts,
        )


def _ts(v: object) -> datetime | None:
    return None if v is None or pd.isna(v) else pd.Timestamp(v).to_pydatetime()  # type: ignore[arg-type]
