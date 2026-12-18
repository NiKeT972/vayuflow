"""Phase 0 source-verification probe.

For each source: does it respond, which Mumbai stations report *right now*, which
pollutants each has, how fresh the latest reading is, the payload shape, and (OpenAQ)
how far back history goes. Then propose a CPCB <-> OpenAQ station mapping.

Outputs:
  docs/probe_results.json              machine-readable findings (committed)
  docs/station_mapping_proposed.csv    mapping for human review (committed)
  docs/probe_raw/<source>_*.json       raw sample payloads (git-ignored)

Usage:  python scripts/probe_sources.py [--skip-history]
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from vayuflow.config import Settings, get_settings
from vayuflow.ingest.http import get_json, make_client
from vayuflow.ingest.ratelimit import RateLimiter
from vayuflow.logs import configure_logging, get_logger
from vayuflow.transform.station_mapping import (
    Station,
    best_matches,
    haversine_m,
    operator_of,
)

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
RAW = DOCS / "probe_raw"
IST = ZoneInfo("Asia/Kolkata")
log = get_logger("probe")

DATA_GOV_URL = "https://api.data.gov.in/resource/{rid}"
OPENAQ_URL = "https://api.openaq.org/v3"
OPEN_METEO_FORECAST = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "wind_direction_10m",
    "precipitation",
    "boundary_layer_height",
]


def _now() -> datetime:
    return datetime.now(UTC)


def _save_raw(name: str, payload: Any) -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    (RAW / f"{name}.json").write_text(json.dumps(payload, indent=2, default=str), "utf-8")


def _shape(obj: Any, depth: int = 0, max_depth: int = 3) -> Any:
    """Compact type skeleton of a JSON payload (for the report)."""
    if depth > max_depth:
        return "…"
    if isinstance(obj, dict):
        return {k: _shape(v, depth + 1, max_depth) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_shape(obj[0], depth + 1, max_depth)] if obj else []
    return type(obj).__name__


def _age_hours(ts: datetime | None) -> float | None:
    return None if ts is None else round((_now() - ts).total_seconds() / 3600, 1)


# --------------------------------------------------------------------------- CPCB
def parse_cpcb_ts(raw: str | None) -> datetime | None:
    """data.gov.in 'last_update' is IST wall-clock, e.g. '15-12-2026 10:00:00'."""
    if not raw:
        return None
    for fmt in ("%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M"):
        try:
            return datetime.strptime(raw.strip(), fmt).replace(tzinfo=IST).astimezone(UTC)
        except ValueError:
            continue
    return None


def _num(v: Any) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def probe_cpcb(s: Settings) -> dict[str, Any]:
    out: dict[str, Any] = {"source": "cpcb_datagov", "resource_id": s.data_gov_in_resource_id}
    if s.data_gov_in_api_key is None:
        out["status"] = "skipped"
        out["reason"] = "DATA_GOV_IN_API_KEY not set"
        return out

    url = DATA_GOV_URL.format(rid=s.data_gov_in_resource_id)
    key = s.data_gov_in_api_key.get_secret_value()
    records: list[dict[str, Any]] = []
    pages = 0
    latencies: list[int] = []
    first_meta: dict[str, Any] = {}
    with make_client() as client:
        for city in s.cpcb_city_list:
            offset, limit = 0, 500
            while True:
                res = get_json(
                    client,
                    url,
                    params={
                        "api-key": key,
                        "format": "json",
                        "limit": limit,
                        "offset": offset,
                        "filters[city]": city,
                    },
                )
                pages += 1
                latencies.append(res.latency_ms)
                if res.status_code != 200 or not isinstance(res.data, dict):
                    out["status"] = "error"
                    out["http_status"] = res.status_code
                    out["error_body"] = str(res.data)[:500]
                    return out
                if not first_meta:
                    first_meta = {k: v for k, v in res.data.items() if k != "records"}
                    _save_raw("cpcb_page1", res.data)
                batch = res.data.get("records", [])
                records.extend(batch)
                total = int(res.data.get("total", 0) or 0)
                offset += limit
                if not batch or offset >= total:
                    break

    field_names = sorted({k for r in records for k in r})
    by_station: dict[str, dict[str, Any]] = {}
    pol_values: dict[str, list[float]] = defaultdict(list)
    dupes = 0
    seen: set[tuple[str, str, str]] = set()
    for r in records:
        name = str(r.get("station", "")).strip()
        st = by_station.setdefault(
            name,
            {
                "station": name,
                "city": r.get("city"),
                "operator": operator_of(name),
                "lat": _num(r.get("latitude")),
                "lon": _num(r.get("longitude")),
                "pollutants": {},
                "last_update_raw": None,
                "last_update_utc": None,
            },
        )
        pid = str(r.get("pollutant_id", "")).strip()
        key_ = (name, pid, str(r.get("last_update")))
        if key_ in seen:
            dupes += 1
        seen.add(key_)
        avg = _num(r.get("avg_value"))
        st["pollutants"][pid] = {
            "avg": avg,
            "min": _num(r.get("min_value")),
            "max": _num(r.get("max_value")),
        }
        if avg is not None:
            pol_values[pid].append(avg)
        ts = parse_cpcb_ts(r.get("last_update"))
        if ts and (st["last_update_utc"] is None or ts > st["last_update_utc"]):
            st["last_update_utc"] = ts
            st["last_update_raw"] = r.get("last_update")

    stations = []
    for st in sorted(by_station.values(), key=lambda x: x["station"]):
        age = _age_hours(st["last_update_utc"])
        stations.append(
            {
                **st,
                "last_update_utc": st["last_update_utc"].isoformat()
                if st["last_update_utc"]
                else None,
                "age_hours": age,
                "reporting_now": age is not None and age <= 3,
                "n_pollutants_with_value": sum(
                    1 for p in st["pollutants"].values() if p["avg"] is not None
                ),
            }
        )

    out.update(
        status="ok",
        pages=pages,
        latency_ms_median=sorted(latencies)[len(latencies) // 2] if latencies else None,
        response_meta_keys=sorted(first_meta),
        response_meta_sample={
            k: first_meta.get(k)
            for k in ("title", "updated_date", "total", "count", "limit", "offset", "version")
        },
        record_fields=field_names,
        record_sample=records[0] if records else None,
        n_records=len(records),
        n_stations=len(stations),
        n_reporting_now=sum(1 for x in stations if x["reporting_now"]),
        duplicate_records=dupes,
        na_value_records=sum(1 for r in records if _num(r.get("avg_value")) is None),
        pollutant_value_ranges={
            p: {"n": len(v), "min": min(v), "max": max(v)} for p, v in sorted(pol_values.items())
        },
        stations=stations,
    )
    return out


# --------------------------------------------------------------------------- OpenAQ
def probe_openaq(s: Settings, *, history: bool) -> dict[str, Any]:
    out: dict[str, Any] = {"source": "openaq_v3"}
    if s.openaq_api_key is None:
        out["status"] = "skipped"
        out["reason"] = "OPENAQ_API_KEY not set"
        return out

    limiter = RateLimiter()
    hdr = {"X-API-Key": s.openaq_api_key.get_secret_value()}
    with make_client() as client:
        res = get_json(
            client,
            f"{OPENAQ_URL}/locations",
            params={
                "coordinates": f"{s.aoi_lat},{s.aoi_lon}",
                "radius": s.aoi_radius_m,
                "limit": 1000,
            },
            headers=hdr,
            limiter=limiter,
        )
        if res.status_code != 200:
            out.update(status="error", http_status=res.status_code, error_body=str(res.data)[:500])
            return out
        _save_raw("openaq_locations", res.data)
        rate_headers = {k: v for k, v in res.headers.items() if k.lower().startswith("x-ratelimit")}
        locs = res.data.get("results", [])

        locations = []
        for loc in locs:
            coords = loc.get("coordinates") or {}
            last = (loc.get("datetimeLast") or {}).get("utc")
            first = (loc.get("datetimeFirst") or {}).get("utc")
            last_dt = datetime.fromisoformat(last.replace("Z", "+00:00")) if last else None
            first_dt = datetime.fromisoformat(first.replace("Z", "+00:00")) if first else None
            sensors = loc.get("sensors") or []
            locations.append(
                {
                    "id": loc.get("id"),
                    "name": loc.get("name"),
                    "locality": loc.get("locality"),
                    "provider": (loc.get("provider") or {}).get("name"),
                    "owner": (loc.get("owner") or {}).get("name"),
                    "is_monitor": loc.get("isMonitor"),
                    "is_mobile": loc.get("isMobile"),
                    "lat": coords.get("latitude"),
                    "lon": coords.get("longitude"),
                    "distance_km": round(
                        haversine_m(s.aoi_lat, s.aoi_lon, coords["latitude"], coords["longitude"])
                        / 1000,
                        1,
                    )
                    if coords.get("latitude") is not None
                    else None,
                    "datetime_first_utc": first,
                    "datetime_last_utc": last,
                    "history_days": (last_dt - first_dt).days if first_dt and last_dt else None,
                    "age_hours": _age_hours(last_dt),
                    "reporting_now": last_dt is not None and _age_hours(last_dt) <= 3,  # type: ignore[operator]
                    "sensors": [
                        {
                            "id": sn.get("id"),
                            "parameter": (sn.get("parameter") or {}).get("name"),
                            "units": (sn.get("parameter") or {}).get("units"),
                        }
                        for sn in sensors
                    ],
                }
            )
        locations.sort(key=lambda x: x["distance_km"] or 999)

        # Hourly sample + 30-day completeness: PM2.5 sensor of each recently active location.
        hourly_checks = []
        if history:
            since = _now() - timedelta(days=30)
            for loc in locations:
                if loc["age_hours"] is None or loc["age_hours"] > 24 * 30:
                    continue
                pm25 = next((x for x in loc["sensors"] if x["parameter"] == "pm25"), None)
                if not pm25:
                    continue
                r = get_json(
                    client,
                    f"{OPENAQ_URL}/sensors/{pm25['id']}/hours",
                    params={
                        "datetime_from": since.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "datetime_to": _now().strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "limit": 1000,
                    },
                    headers=hdr,
                    limiter=limiter,
                )
                if not hourly_checks:
                    _save_raw("openaq_sensor_hours", r.data)
                rows = r.data.get("results", []) if isinstance(r.data, dict) else []
                hourly_checks.append(
                    {
                        "location_id": loc["id"],
                        "location": loc["name"],
                        "sensor_id": pm25["id"],
                        "http_status": r.status_code,
                        "hours_returned_30d": len(rows),
                        "completeness_30d_pct": round(100 * len(rows) / (30 * 24), 1),
                        "sample": rows[0] if rows else None,
                    }
                )
            if hourly_checks:
                out["hours_payload_shape"] = _shape(hourly_checks[0]["sample"])

    out.update(
        status="ok",
        rate_limit_headers=rate_headers,
        location_payload_shape=_shape(locs[0]) if locs else None,
        n_locations=len(locations),
        n_reporting_now=sum(1 for x in locations if x["reporting_now"]),
        locations=locations,
        hourly_checks=hourly_checks,
    )
    return out


# --------------------------------------------------------------------------- Open-Meteo
def probe_open_meteo(s: Settings) -> dict[str, Any]:
    out: dict[str, Any] = {"source": "open_meteo"}
    base = {
        "latitude": s.aoi_lat,
        "longitude": s.aoi_lon,
        "hourly": ",".join(WEATHER_VARS),
        "timezone": "UTC",
    }
    with make_client() as client:
        fc = get_json(
            client, OPEN_METEO_FORECAST, params={**base, "past_days": 2, "forecast_days": 1}
        )
        _save_raw("open_meteo_forecast", fc.data)
        hourly = fc.data.get("hourly", {}) if isinstance(fc.data, dict) else {}
        times = hourly.get("time", [])
        now_iso = _now().strftime("%Y-%m-%dT%H:00")
        nulls = {v: sum(1 for x in hourly.get(v, []) if x is None) for v in WEATHER_VARS}

        archive_checks = []
        for label, day in [
            ("one_year_ago", (_now() - timedelta(days=365)).date()),
            ("three_days_ago", (_now() - timedelta(days=3)).date()),
            ("eight_days_ago", (_now() - timedelta(days=8)).date()),
        ]:
            r = get_json(
                client,
                OPEN_METEO_ARCHIVE,
                params={**base, "start_date": day.isoformat(), "end_date": day.isoformat()},
            )
            h = r.data.get("hourly", {}) if isinstance(r.data, dict) else {}
            archive_checks.append(
                {
                    "label": label,
                    "date": day.isoformat(),
                    "http_status": r.status_code,
                    "hours": len(h.get("time", [])),
                    "null_counts": {
                        v: sum(1 for x in h.get(v, []) if x is None) for v in WEATHER_VARS
                    },
                }
            )
            if label == "one_year_ago":
                _save_raw("open_meteo_archive", r.data)

    out.update(
        status="ok" if fc.status_code == 200 else "error",
        http_status=fc.status_code,
        latency_ms=fc.latency_ms,
        grid_point={
            "lat": fc.data.get("latitude"),
            "lon": fc.data.get("longitude"),
            "elevation": fc.data.get("elevation"),
        },
        units=fc.data.get("hourly_units"),
        payload_shape=_shape({k: v for k, v in fc.data.items() if k != "hourly"}),
        hours_returned=len(times),
        current_hour_present=now_iso in times,
        null_counts_forecast=nulls,
        archive_checks=archive_checks,
    )
    return out


# --------------------------------------------------------------------------- mapping
def _iso(raw: str | None) -> datetime | None:
    return datetime.fromisoformat(raw.replace("Z", "+00:00")) if raw else None


def propose_mapping(cpcb: dict[str, Any], openaq: dict[str, Any]) -> list[dict[str, Any]]:
    if cpcb.get("status") != "ok" or openaq.get("status") != "ok":
        return []
    left = [
        Station("cpcb", st["station"], st["station"], st["lat"], st["lon"])
        for st in cpcb["stations"]
    ]
    right = [
        Station(
            "openaq",
            str(loc["id"]),
            loc["name"] or "",
            loc["lat"],
            loc["lon"],
            _iso(loc.get("datetime_last_utc")),
        )
        for loc in openaq["locations"]
        if not loc.get("is_mobile")
    ]
    rows = []
    for m in best_matches(left, right):
        rows.append(
            {
                "cpcb_station": m.left.name,
                "operator": operator_of(m.left.name),
                "cpcb_lat": m.left.lat,
                "cpcb_lon": m.left.lon,
                "openaq_location_id": m.right.source_id if m.right else None,
                "openaq_name": m.right.name if m.right else None,
                "distance_m": round(m.distance_m) if m.distance_m is not None else None,
                "name_score": round(m.name_score),
                "confidence": m.confidence.value,
                "reason": m.reason,
            }
        )
    return rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument(
        "--skip-history", action="store_true", help="skip OpenAQ per-sensor hourly checks"
    )
    args = ap.parse_args(argv)

    s = get_settings()
    configure_logging(s.log_level, s.secret_values())
    started = _now()
    results: dict[str, Any] = {
        "probed_at_utc": started.isoformat(),
        "aoi": {
            "lat": s.aoi_lat,
            "lon": s.aoi_lon,
            "radius_m": s.aoi_radius_m,
            "cpcb_cities": s.cpcb_city_list,
        },
    }

    for name, fn in [
        ("cpcb", lambda: probe_cpcb(s)),
        ("openaq", lambda: probe_openaq(s, history=not args.skip_history)),
        ("open_meteo", lambda: probe_open_meteo(s)),
    ]:
        log.info("probe.start", source=name)
        try:
            results[name] = fn()
        except Exception as exc:  # a broken source must not stop the others
            log.exception("probe.failed", source=name)
            results[name] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
        summary = {
            k: results[name].get(k)
            for k in (
                "status",
                "reason",
                "n_stations",
                "n_locations",
                "n_reporting_now",
                "http_status",
            )
        }
        log.info("probe.done", source=name, **{k: v for k, v in summary.items() if v is not None})

    mapping = propose_mapping(results["cpcb"], results["openaq"])
    results["mapping"] = mapping
    DOCS.mkdir(exist_ok=True)
    text = json.dumps(results, indent=2, default=str) + "\n"
    (DOCS / "probe_results.json").write_text(text, "utf-8")
    if mapping:
        with (DOCS / "station_mapping_proposed.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(mapping[0]))
            w.writeheader()
            w.writerows(mapping)
    log.info(
        "probe.complete",
        seconds=round((_now() - started).total_seconds(), 1),
        mapping_rows=len(mapping),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
