"""Open-Meteo weather connector (no key).

Recent hours come from the forecast API (it serves the last ~3 months via start_hour/end_hour);
older windows come from the archive API (ERA5 + model reanalysis), so the same connector
serves both hourly runs and backfills.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import httpx

from vayuflow.ingest.base import (
    FetchOutcome,
    RawPage,
    SourceError,
    floor_hour,
    hour_window,
    utc_now,
)
from vayuflow.ingest.http import get_json
from vayuflow.logs import get_logger

log = get_logger(__name__)

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARS: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "wind_direction_10m",
    "precipitation",
    "boundary_layer_height",
)
EXPECTED_FIELDS = frozenset({"time", *HOURLY_VARS})
FORECAST_MAX_PAST_DAYS = 85  # API allows 92; keep a margin


def columnar_to_rows(hourly: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """{'time': [...], 'x': [...]} -> [{'time': t0, 'x': x0}, ...]"""
    times = hourly.get("time") or []
    keys = list(hourly)
    return [
        {k: (hourly[k][i] if i < len(hourly[k]) else None) for k in keys} for i in range(len(times))
    ]


@dataclass
class OpenMeteoSource:
    lat: float
    lon: float
    lookback_hours: int = 3
    name: str = "open_meteo"
    variables: tuple[str, ...] = field(default=HOURLY_VARS)

    def fetch(self, client: httpx.Client, target_hour: datetime) -> FetchOutcome:
        start, end = hour_window(target_hour, self.lookback_hours)
        return self.fetch_range(client, start, end, target_hour=floor_hour(target_hour))

    def fetch_range(
        self, client: httpx.Client, start: datetime, end: datetime, *, target_hour: datetime
    ) -> FetchOutcome:
        base: dict[str, Any] = {
            "latitude": self.lat,
            "longitude": self.lon,
            "hourly": ",".join(self.variables),
            "timezone": "UTC",
        }
        last_hour = end - timedelta(hours=1)
        if start >= utc_now() - timedelta(days=FORECAST_MAX_PAST_DAYS):
            url = FORECAST_URL
            params = {
                **base,
                "start_hour": start.strftime("%Y-%m-%dT%H:%M"),
                "end_hour": last_hour.strftime("%Y-%m-%dT%H:%M"),
            }
        else:
            url = ARCHIVE_URL
            params = {
                **base,
                "start_date": start.date().isoformat(),
                "end_date": last_hour.date().isoformat(),
            }

        res = get_json(client, url, params=params)
        if res.status_code != 200 or not isinstance(res.data, dict) or "hourly" not in res.data:
            reason = res.data.get("reason") if isinstance(res.data, dict) else None
            raise SourceError(
                f"open-meteo returned {res.status_code}: {reason or 'no hourly block'}",
                http_status=res.status_code,
                requests=res.attempts,
            )

        rows = columnar_to_rows(res.data["hourly"])
        lo, hi = start.strftime("%Y-%m-%dT%H:%M"), end.strftime("%Y-%m-%dT%H:%M")
        rows = [r for r in rows if lo <= str(r.get("time")) < hi]  # archive returns whole days
        page = RawPage(
            source=self.name,
            entity="weather_hour",
            endpoint=url,
            params=params,
            target_hour=target_hour,
            http_status=res.status_code,
            latency_ms=res.latency_ms,
            payload=res.data,
            records=rows,
        )
        log.info("open_meteo.fetched", rows=len(rows), endpoint=url, latency_ms=res.latency_ms)
        return FetchOutcome([page], res.attempts, [res.latency_ms], res.status_code)
