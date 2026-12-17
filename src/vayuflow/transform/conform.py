"""Row-level bronze -> silver conformance, shared by the pandas and Spark engines.

Everything here looks at one bronze record at a time: flatten, cast, normalise units, convert
to UTC and apply the hard rules. Anything that needs other rows (dedupe, station mapping,
stuck/spike flags) lives in the engines. Keeping this pure means both engines produce
identical rows and it is unit-testable without either.

Hard-rule failures go in ``reasons`` and send the row to quarantine. Soft problems go in
``flags`` and the row is still loaded.
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")

POLLUTANTS = ("pm25", "pm10", "no2", "so2", "co", "o3", "nh3")

# Source spellings -> canonical id
POLLUTANT_ALIASES: dict[str, str] = {
    "pm2.5": "pm25", "pm25": "pm25", "pm10": "pm10", "no2": "no2", "so2": "so2",
    "co": "co", "o3": "o3", "ozone": "o3", "nh3": "nh3",
}  # fmt: skip

# Canonical units follow CPCB's National AQI: ug/m3, except CO in mg/m3.
CANONICAL_UNIT: dict[str, str] = {p: "ug/m3" for p in POLLUTANTS} | {"co": "mg/m3"}

# Molecular weights for ppm/ppb -> mass concentration at 25 degC, 1 atm (molar volume 24.45 L).
MOLAR_VOLUME_L = 24.45
MOLECULAR_WEIGHT = {"no2": 46.0055, "so2": 64.066, "co": 28.010, "o3": 47.997, "nh3": 17.031}

# Physically plausible maxima in canonical units. Above this is a sensor/transmission fault,
# not pollution (Delhi's worst hourly PM2.5 is ~1,000 ug/m3). Tune from probe data.
MAX_PLAUSIBLE: dict[str, float] = {
    "pm25": 1000.0, "pm10": 2000.0, "no2": 1000.0, "so2": 1000.0,
    "co": 50.0, "o3": 1000.0, "nh3": 1000.0,
}  # fmt: skip

WEATHER_RANGES: dict[str, tuple[float, float]] = {
    "temperature_c": (0.0, 50.0),  # Mumbai record range is ~7-43 degC
    "relative_humidity_pct": (0.0, 100.0),
    "wind_speed_kmh": (0.0, 250.0),
    "wind_direction_deg": (0.0, 360.0),
    "precipitation_mm": (0.0, 500.0),
    "boundary_layer_height_m": (0.0, 6000.0),
}
OPEN_METEO_FIELDS = {
    "temperature_2m": "temperature_c",
    "relative_humidity_2m": "relative_humidity_pct",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_direction_10m": "wind_direction_deg",
    "precipitation": "precipitation_mm",
    "boundary_layer_height": "boundary_layer_height_m",
}

# CPCB's last_update is the END of the averaging hour, in IST ("15-12-2026 10:00:00" covers
# 09:00-10:00 IST).
CPCB_TIMESTAMP_IS_PERIOD_END = True

# data.gov.in's "Real time AQI" feed publishes per-pollutant AQI SUB-INDICES, not
# concentrations: avg_value is the sub-index of the trailing 24 h mean (8 h for CO/O3), and
# min/max are the day's lowest/highest. Verified 2026-12-17 against OpenAQ's hourly
# concentrations for the same stations (Colaba PM2.5: 36.2 ug/m3 24 h mean -> sub-index 60;
# CPCB avg_value 60). So CPCB rows carry this unit, never feed our AQI maths, and serve as
# the regulator's published figure to cross-check our computed AQI against.
CPCB_UNIT = "aqi_subindex"
SUBINDEX_MAX = 500.0
OPENAQ_MIN_COVERAGE_PCT = 75.0  # CPCB's own minimum-data rule is 75% of the hour

# Every field an engine may see. Spark needs one fixed schema; pandas just uses the keys.
PARSED_FIELDS: tuple[str, ...] = (
    "kind",  # reading | weather | reference
    "source_station_id", "station_name", "lat", "lon", "operator",
    "pollutant", "observed_hour", "value", "unit", "raw_value", "raw_unit",
    "location_key", *WEATHER_RANGES,
    "flags", "reasons",
    "last_seen",  # reference rows: when the source last heard from this station
)  # fmt: skip


def _blank(kind: str) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(PARSED_FIELDS)
    row.update(kind=kind, flags=[], reasons=[])
    return row


def to_float(raw: Any) -> float | None:
    """'61' -> 61.0; 'NA', '', None, 'nan', inf -> None."""
    if raw is None or isinstance(raw, bool):
        return None
    try:
        v = float(str(raw).strip())
    except ValueError:
        return None
    return v if math.isfinite(v) else None


def normalise_unit(unit: str | None) -> str | None:
    if unit is None:
        return None
    u = unit.strip().lower().replace("µ", "u").replace("μ", "u").replace("³", "3")
    u = u.replace(" ", "").replace("^", "")
    return {"ug/m3": "ug/m3", "mg/m3": "mg/m3", "ppm": "ppm", "ppb": "ppb"}.get(u)


def convert(pollutant: str, value: float, unit: str) -> float | None:
    """Convert to the canonical unit for ``pollutant``; None if there's no sound conversion."""
    target = CANONICAL_UNIT[pollutant]
    if unit == target:
        return value
    if unit in ("ppm", "ppb"):
        mw = MOLECULAR_WEIGHT.get(pollutant)
        if mw is None:  # PM has no ppm
            return None
        mg_m3 = (value if unit == "ppm" else value / 1000.0) * mw / MOLAR_VOLUME_L
        return mg_m3 if target == "mg/m3" else mg_m3 * 1000.0
    if unit == "mg/m3" and target == "ug/m3":
        return value * 1000.0
    if unit == "ug/m3" and target == "mg/m3":
        return value / 1000.0
    return None


def _check_value(row: dict[str, Any]) -> None:
    """Shared hard rules for a pollutant reading."""
    v, pol = row["value"], row["pollutant"]
    if row["source_station_id"] in (None, ""):
        row["reasons"].append("missing_station")
    if row["observed_hour"] is None:
        row["reasons"].append("missing_timestamp")
    if pol is None:
        row["reasons"].append("unknown_pollutant")
        return
    if v is None:
        if "unparseable_value" not in row["reasons"] and "unknown_unit" not in row["reasons"]:
            row["reasons"].append("missing_value")
        return
    if v < 0:
        row["reasons"].append("negative_value")
    elif v > (SUBINDEX_MAX if row["unit"] == CPCB_UNIT else MAX_PLAUSIBLE[pol]):
        row["reasons"].append("above_plausible_max")


def parse_cpcb(rec: dict[str, Any]) -> dict[str, Any]:
    row = _blank("reading")
    station = (rec.get("station") or "").strip() or None
    row.update(
        source_station_id=station,  # data.gov.in has no station id; the name is the id
        station_name=station,
        lat=to_float(rec.get("latitude")),
        lon=to_float(rec.get("longitude")),
        raw_value=None if rec.get("avg_value") is None else str(rec.get("avg_value")),
        raw_unit=None,
    )
    raw_pol = str(rec.get("pollutant_id") or "").strip().lower()
    row["pollutant"] = POLLUTANT_ALIASES.get(raw_pol)

    ts = rec.get("last_update")
    if ts:
        try:
            local = datetime.strptime(str(ts).strip(), "%d-%m-%Y %H:%M:%S").replace(tzinfo=IST)
            hour = local.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
            if CPCB_TIMESTAMP_IS_PERIOD_END:
                hour -= timedelta(hours=1)
            row["observed_hour"] = hour
        except ValueError:
            row["reasons"].append("bad_timestamp")

    raw_v = rec.get("avg_value")
    value = to_float(raw_v)
    if value is None and raw_v not in (None, "", "NA", "na", "None"):
        row["reasons"].append("unparseable_value")
    if row["pollutant"] is not None and value is not None:
        row["unit"] = CPCB_UNIT  # a sub-index, not a concentration (see CPCB_UNIT)
        row["value"] = value
        lo, hi = to_float(rec.get("min_value")), to_float(rec.get("max_value"))
        if lo is not None and hi is not None and not lo <= value <= hi:
            row["flags"].append("avg_outside_min_max")
    _check_value(row)
    return row


def parse_openaq_hour(rec: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    row = _blank("reading")
    loc = params.get("location_id")
    row["source_station_id"] = None if loc is None else str(loc)
    param = rec.get("parameter") or {}
    row["pollutant"] = POLLUTANT_ALIASES.get(str(param.get("name") or "").strip().lower())
    row["raw_unit"] = param.get("units")
    raw_v = rec.get("value")
    row["raw_value"] = None if raw_v is None else str(raw_v)

    start = ((rec.get("period") or {}).get("datetimeFrom") or {}).get("utc")
    if start:
        try:
            t = datetime.fromisoformat(str(start).replace("Z", "+00:00")).astimezone(UTC)
            row["observed_hour"] = t.replace(minute=0, second=0, microsecond=0)
        except ValueError:
            row["reasons"].append("bad_timestamp")

    value = to_float(raw_v)
    if value is None and raw_v is not None:
        row["reasons"].append("unparseable_value")
    unit = normalise_unit(row["raw_unit"])
    if row["pollutant"] is not None and value is not None:
        conv = None if unit is None else convert(row["pollutant"], value, unit)
        if conv is None:
            row["reasons"].append("unknown_unit")
        else:
            row["value"], row["unit"] = conv, CANONICAL_UNIT[row["pollutant"]]

    if (rec.get("flagInfo") or {}).get("hasFlags"):
        row["flags"].append("source_flagged")
    pct = to_float((rec.get("coverage") or {}).get("percentComplete"))
    if pct is not None and pct < OPENAQ_MIN_COVERAGE_PCT:
        row["flags"].append("low_coverage")
    _check_value(row)
    return row


def parse_openaq_location(rec: dict[str, Any]) -> dict[str, Any]:
    row = _blank("reference")
    coords = rec.get("coordinates") or {}
    row.update(
        source_station_id=None if rec.get("id") is None else str(rec["id"]),
        station_name=rec.get("name"),
        lat=to_float(coords.get("latitude")),
        lon=to_float(coords.get("longitude")),
        operator=(rec.get("owner") or {}).get("name"),
        last_seen=_utc((rec.get("datetimeLast") or {}).get("utc")),
    )
    return row


def _utc(raw: Any) -> datetime | None:
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00")) if raw else None
    except ValueError:
        return None


def parse_open_meteo(rec: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    row = _blank("weather")
    row["location_key"] = f"om:{params.get('latitude')},{params.get('longitude')}"
    t = rec.get("time")
    if t:
        try:  # requested with timezone=UTC, so naive times are UTC
            row["observed_hour"] = datetime.fromisoformat(str(t)).replace(tzinfo=UTC)
        except ValueError:
            row["reasons"].append("bad_timestamp")
    else:
        row["reasons"].append("missing_timestamp")
    present = 0
    for src_field, col in OPEN_METEO_FIELDS.items():
        v = to_float(rec.get(src_field))
        if v is None:
            continue
        present += 1
        lo, hi = WEATHER_RANGES[col]
        if lo <= v <= hi:
            row[col] = v
        else:
            row["reasons"].append(f"{col}_out_of_range")
    if present == 0:
        row["reasons"].append("missing_value")
    elif present < len(OPEN_METEO_FIELDS):
        row["flags"].append("partial_weather")
    return row


def parse_bronze_record(
    source: str, entity: str, payload: str, params: str | None
) -> dict[str, Any]:
    """One bronze lake row -> one parsed row. Never raises: problems become ``reasons``."""
    try:
        rec = json.loads(payload)
    except (TypeError, ValueError):
        row = _blank("reading")
        row["reasons"].append("unparseable_payload")
        return row
    try:
        p = json.loads(params) if params else {}
    except ValueError:
        p = {}
    if source == "cpcb" and entity == "record":
        return parse_cpcb(rec)
    if source == "openaq" and entity == "hour":
        return parse_openaq_hour(rec, p)
    if source == "openaq" and entity == "location":
        return parse_openaq_location(rec)
    if source == "open_meteo" and entity == "weather_hour":
        return parse_open_meteo(rec, p)
    row = _blank("reading")
    row["reasons"].append("unsupported_entity")  # quarantined, so reconciliation still balances
    return row
