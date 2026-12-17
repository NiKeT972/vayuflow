"""pandera contract for a silver batch, checked in memory before anything is loaded.

conform.py already quarantines bad *rows*; this guards the *batch*: if an engine bug ever
emits a wrong type, a duplicate natural key or an out-of-range value, the load is refused
instead of the bad batch reaching Postgres.
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa

from vayuflow.transform.conform import (
    CANONICAL_UNIT,
    CPCB_UNIT,
    MAX_PLAUSIBLE,
    POLLUTANTS,
    SUBINDEX_MAX,
)  # fmt: skip


def _utc_hour(s: pd.Series) -> bool:
    ts = pd.to_datetime(s, utc=True)
    return bool(ts.notna().all() and (ts == ts.dt.floor("h")).all())


_is_index = lambda df: df["source"] == "cpcb"  # noqa: E731 - CPCB rows are sub-indices
_max_ok = pa.Check(
    lambda df: (
        df["value"] <= df["pollutant"].map(MAX_PLAUSIBLE).where(~_is_index(df), SUBINDEX_MAX)
    ),
    name="value_le_plausible_max",
)
_unit_ok = pa.Check(
    lambda df: df["unit"] == df["pollutant"].map(CANONICAL_UNIT).where(~_is_index(df), CPCB_UNIT),
    name="canonical_unit_or_cpcb_subindex",
)

SILVER_READINGS = pa.DataFrameSchema(
    {
        "station_key": pa.Column(str, nullable=False),
        "pollutant": pa.Column(str, pa.Check.isin(POLLUTANTS)),
        "observed_hour": pa.Column(
            checks=pa.Check(_utc_hour, element_wise=False, name="utc_whole_hour")
        ),
        "source": pa.Column(str, pa.Check.isin(["cpcb", "openaq"])),
        "value": pa.Column(float, pa.Check.ge(0), nullable=False),
        "unit": pa.Column(str),
    },
    checks=[_max_ok, _unit_ok],
    unique=["station_key", "pollutant", "observed_hour", "source"],
    coerce=False,
    strict=False,
)

SILVER_WEATHER = pa.DataFrameSchema(
    {
        "location_key": pa.Column(str, nullable=False),
        "observed_hour": pa.Column(
            checks=pa.Check(_utc_hour, element_wise=False, name="utc_whole_hour")
        ),
        "relative_humidity_pct": pa.Column(float, pa.Check.in_range(0, 100), nullable=True),
    },
    unique=["location_key", "observed_hour"],
    strict=False,
)


def validate_batch(readings: pd.DataFrame, weather: pd.DataFrame) -> list[str]:
    """Return failure messages (empty = valid). Lazy, so every problem is reported at once."""
    problems: list[str] = []
    for name, schema, df in (("readings", SILVER_READINGS, readings),
                             ("weather", SILVER_WEATHER, weather)):  # fmt: skip
        if df.empty:
            continue
        try:
            schema.validate(df, lazy=True)
        except pa.errors.SchemaErrors as exc:
            fc = exc.failure_cases
            for (col, chk), grp in fc.groupby(["column", "check"], dropna=False):
                problems.append(f"{name}.{col}: {chk} ({len(grp)} rows)")
    return problems
