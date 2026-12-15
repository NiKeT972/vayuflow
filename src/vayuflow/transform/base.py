"""Silver engine contract, shared by the pandas and Spark implementations."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import pandas as pd

from vayuflow.storage.lake import LakeWriter
from vayuflow.transform.station_mapping import Station

READING_COLS = [
    "station_key", "pollutant", "observed_hour", "source", "source_station_id", "value",
    "unit", "raw_value", "raw_unit", "flags", "request_key", "ingested_at",
]  # fmt: skip
WEATHER_COLS = [
    "location_key", "observed_hour", "temperature_c", "relative_humidity_pct",
    "wind_speed_kmh", "wind_direction_deg", "precipitation_mm", "boundary_layer_height_m",
    "flags", "request_key", "ingested_at",
]  # fmt: skip
QUARANTINE_COLS = [
    "source", "request_key", "record_index", "entity", "reasons", "observed_hour",
    "source_station_id", "pollutant", "raw",
]  # fmt: skip
COUNT_KEYS = ("bronze_rows", "loaded", "quarantined", "duplicates", "reference_rows")


@dataclass
class SilverOutput:
    readings: pd.DataFrame
    weather: pd.DataFrame
    quarantine: pd.DataFrame
    counts: dict[str, dict[str, int]] = field(default_factory=dict)

    def balanced(self, source: str) -> bool:
        c = self.counts[source]
        return c["bronze_rows"] == c["loaded"] + c["quarantined"] + c["duplicates"]


class SilverEngine(Protocol):
    name: str

    def parse(self, lake_root: str | Path, sources: list[str], start: datetime, end: datetime
              ) -> Any: ...  # fmt: skip

    def catalogue(self, parsed: Any) -> list[Station]: ...

    def finish(
        self,
        parsed: Any,
        station_keys: dict[tuple[str, str], str],
        history: pd.DataFrame | None,
    ) -> SilverOutput: ...


def bronze_files(
    lake_root: str | Path, sources: list[str], start: datetime, end: datetime
) -> list[Path]:
    """Parquet files for target hours in [start, end). Partition pruning by path, so a
    30-day backfill touches 720 x sources directories and nothing else."""
    lake = LakeWriter(lake_root)
    out: list[Path] = []
    h = start
    while h < end:
        for s in sources:
            d = lake.partition_dir(s, h)
            if d.is_dir():
                out.extend(sorted(d.glob("[!.]*.parquet")))
        h += timedelta(hours=1)
    return out


def count_by_source(**series: Iterable[str]) -> dict[str, dict[str, int]]:
    """count_by_source(bronze=..., loaded=...) -> {source: {'bronze_rows': n, ...}}."""
    names = {"bronze": "bronze_rows", "reference": "reference_rows"}
    counters = {names.get(k, k): Counter(v) for k, v in series.items()}
    sources = set().union(*counters.values())
    return {s: {k: int(counters.get(k, Counter())[s]) for k in COUNT_KEYS} for s in sources}


def get_engine(name: str) -> SilverEngine:
    """'spark' falls back to pandas when PySpark (or Java) isn't available."""
    from vayuflow.logs import get_logger

    if name == "spark":
        try:
            from vayuflow.transform.silver_spark import SparkEngine

            return SparkEngine()
        except Exception as exc:  # ImportError, or JVM failed to start
            get_logger(__name__).warning("silver.spark_unavailable_fallback", error=str(exc))
    from vayuflow.transform.silver_pandas import PandasEngine

    return PandasEngine()
