"""OpenAQ v3 connector.

1. Discover locations within ``radius_m`` of the AOI centre (``/v3/locations``).
2. For every sensor that reported within ``active_within_hours``, pull hourly aggregates
   (``/v3/sensors/{id}/hours``) for the window. The same call with a wider window
   is the backfill path.

Budget: free tier is 60 req/min and 2,000 req/h. One hourly run is
1 + (#active sensors x pages), about 100-150 requests, paced by :class:`RateLimiter`.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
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
    iso_z,
)
from vayuflow.ingest.http import get_json
from vayuflow.ingest.ratelimit import RateLimiter
from vayuflow.logs import get_logger

log = get_logger(__name__)

BASE_URL = "https://api.openaq.org/v3"
PAGE_LIMIT = 1000
MAX_PAGES_PER_SENSOR = 50
# Provisional contracts from the v3 docs; the probe confirms them once the key is set.
EXPECTED_LOCATION_FIELDS = frozenset(
    {
        "id", "name", "locality", "timezone", "country", "owner", "provider", "isMobile",
        "isMonitor", "instruments", "sensors", "coordinates", "licenses", "bounds", "distance",
        "datetimeFirst", "datetimeLast",
    }
)  # fmt: skip
EXPECTED_HOUR_FIELDS = frozenset(
    {"value", "flagInfo", "parameter", "period", "coordinates", "summary", "coverage"}
)


# Only the pollutants CPCB's AQI uses. Locations also carry temperature, humidity, wind,
# NO and NOx sensors: fetching those cost ~40% of all requests just to be quarantined.
AQI_PARAMETERS = frozenset({"pm25", "pm10", "no2", "so2", "co", "o3", "nh3"})


def _parameter(sensor: dict[str, Any]) -> str | None:
    p = sensor.get("parameter")
    return p.get("name") if isinstance(p, dict) else None


def _parse_utc(obj: dict[str, Any] | None) -> datetime | None:
    if not obj or not obj.get("utc"):
        return None
    return datetime.fromisoformat(str(obj["utc"]).replace("Z", "+00:00"))


@dataclass
class OpenAQSource:
    api_key: str
    lat: float
    lon: float
    radius_m: int = 25_000
    lookback_hours: int = 3
    active_within_hours: int = 48
    workers: int = 4  # concurrent sensor requests; the shared limiter still caps the rate
    name: str = "openaq"
    limiter: RateLimiter = field(default_factory=RateLimiter)

    @property
    def _headers(self) -> dict[str, str]:
        return {"X-API-Key": self.api_key}

    def _get(self, client: httpx.Client, path: str, params: dict[str, Any]) -> Any:
        return get_json(
            client, f"{BASE_URL}{path}", params=params, headers=self._headers, limiter=self.limiter
        )

    def fetch(self, client: httpx.Client, target_hour: datetime) -> FetchOutcome:
        start, end = hour_window(target_hour, self.lookback_hours)
        return self.fetch_range(client, start, end, target_hour=floor_hour(target_hour))

    def fetch_range(
        self, client: httpx.Client, start: datetime, end: datetime, *, target_hour: datetime
    ) -> FetchOutcome:
        pages: list[RawPage] = []
        latencies: list[int] = []
        requests = 0

        loc_params: dict[str, Any] = {
            "coordinates": f"{self.lat},{self.lon}",
            "radius": self.radius_m,
            "limit": PAGE_LIMIT,
        }
        res = self._get(client, "/locations", loc_params)
        requests += res.attempts
        latencies.append(res.latency_ms)
        if res.status_code != 200 or not isinstance(res.data, dict) or "results" not in res.data:
            raise SourceError(
                f"openaq /locations returned {res.status_code}",
                http_status=res.status_code,
                requests=requests,
            )
        locations: list[dict[str, Any]] = res.data["results"]
        pages.append(
            RawPage(self.name, "location", f"{BASE_URL}/locations", loc_params, target_hour,
                    res.status_code, res.latency_ms, res.data, locations)
        )  # fmt: skip

        # Only sensors that have reported recently relative to the window being fetched.
        cutoff = start - timedelta(hours=self.active_within_hours)
        sensors: list[tuple[int, int]] = []  # (location_id, sensor_id)
        for loc in locations:
            if loc.get("isMobile"):
                continue
            last = _parse_utc(loc.get("datetimeLast"))
            first = _parse_utc(loc.get("datetimeFirst"))
            if last is None or last < cutoff or (first is not None and first >= end):
                continue
            sensors.extend(
                (loc["id"], s["id"])
                for s in loc.get("sensors") or []
                if "id" in s and _parameter(s) in AQI_PARAMETERS
            )

        # Requests are latency-bound (~3 s each), so a few threads keep the shared limiter
        # busy; results are re-assembled in sensor order so the bronze output is stable.
        with ThreadPoolExecutor(max_workers=max(1, self.workers)) as pool:
            results = list(
                pool.map(lambda ls: self._fetch_sensor(client, *ls, start, end, target_hour),
                         sensors)
            )  # fmt: skip
        failures = 0
        for s_pages, s_requests, s_latencies, s_failed in results:
            pages.extend(s_pages)
            requests += s_requests
            latencies.extend(s_latencies)
            failures += s_failed

        if sensors and failures == len(sensors):
            raise SourceError("openaq: every sensor request failed", requests=requests)
        log.info(
            "openaq.fetched",
            locations=len(locations),
            active_sensors=len(sensors),
            sensor_failures=failures,
            requests=requests,
        )
        return FetchOutcome(pages, requests, latencies, 200)

    def _fetch_sensor(
        self,
        client: httpx.Client,
        loc_id: int,
        sensor_id: int,
        start: datetime,
        end: datetime,
        target_hour: datetime,
    ) -> tuple[list[RawPage], int, list[int], int]:
        """All pages of one sensor's hours. Returns (pages, requests, latencies, failed 0/1)."""
        pages: list[RawPage] = []
        latencies: list[int] = []
        requests = 0
        failures = 0
        page_no = 1
        while page_no <= MAX_PAGES_PER_SENSOR:
            params: dict[str, Any] = {
                "datetime_from": iso_z(start),
                "datetime_to": iso_z(end),
                "limit": PAGE_LIMIT,
                "page": page_no,
            }
            path = f"/sensors/{sensor_id}/hours"
            try:
                r = self._get(client, path, params)
            except SourceError as exc:  # 5xx/429 after retries: skip this sensor only
                failures += 1
                requests += exc.requests
                log.warning("openaq.sensor_failed", sensor_id=sensor_id,
                            status=exc.http_status)  # fmt: skip
                break
            requests += r.attempts
            latencies.append(r.latency_ms)
            if r.status_code != 200 or not isinstance(r.data, dict):
                # One bad sensor should not sink the source: log and continue.
                failures += 1
                log.warning("openaq.sensor_failed", sensor_id=sensor_id, status=r.status_code)
                break
            rows = r.data.get("results") or []
            pages.append(
                RawPage(self.name, "hour", f"{BASE_URL}{path}",
                        {**params, "location_id": loc_id}, target_hour,
                        r.status_code, r.latency_ms, r.data, rows)
            )  # fmt: skip
            if len(rows) < PAGE_LIMIT:
                break
            page_no += 1
        return pages, requests, latencies, failures
