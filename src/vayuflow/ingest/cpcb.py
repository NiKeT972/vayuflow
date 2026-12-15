"""CPCB real-time AQI connector (data.gov.in resource 3b01bcb8-...).

The feed is a *snapshot*: one record per station x pollutant for the latest hour only.
No history, so an hour that is missed here can only be backfilled from OpenAQ.

The API key travels in the query string. It is stripped from the params that are stored
in bronze and from every log line.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx

from vayuflow.ingest.base import FetchOutcome, RawPage, SourceError, floor_hour
from vayuflow.ingest.http import get_json
from vayuflow.logs import get_logger

log = get_logger(__name__)

BASE_URL = "https://api.data.gov.in/resource/{resource_id}"
PAGE_SIZE = 500
MAX_PAGES = 20  # Mumbai is ~25 stations x 7 pollutants; 20 pages is a runaway guard
# Provisional contract (from the data.gov.in docs). Confirm against the probe once the key is set.
EXPECTED_FIELDS = frozenset(
    {
        "country",
        "state",
        "city",
        "station",
        "last_update",
        "latitude",
        "longitude",
        "pollutant_id",
        "min_value",
        "max_value",
        "avg_value",
    }
)


@dataclass
class CpcbSource:
    api_key: str
    resource_id: str
    cities: list[str]
    name: str = "cpcb"

    def fetch(self, client: httpx.Client, target_hour: datetime) -> FetchOutcome:
        url = BASE_URL.format(resource_id=self.resource_id)
        pages: list[RawPage] = []
        latencies: list[int] = []
        requests = 0
        status: int | None = None
        for city in self.cities:
            offset = 0
            for _ in range(MAX_PAGES):
                params: dict[str, Any] = {
                    "format": "json",
                    "limit": PAGE_SIZE,
                    "offset": offset,
                    "filters[city]": city,
                }
                res = get_json(client, url, params={**params, "api-key": self.api_key})
                requests += res.attempts
                latencies.append(res.latency_ms)
                status = res.status_code
                body = res.data
                if res.status_code != 200 or not isinstance(body, dict) or "records" not in body:
                    msg = (
                        body.get("error") or body.get("message") if isinstance(body, dict) else None
                    )
                    raise SourceError(
                        f"data.gov.in returned {res.status_code}: {msg or 'no records field'}",
                        http_status=res.status_code,
                        requests=requests,
                    )
                records = body.get("records") or []
                pages.append(
                    RawPage(
                        source=self.name,
                        entity="record",
                        endpoint=url,
                        params=params,  # without api-key
                        target_hour=floor_hour(target_hour),
                        http_status=res.status_code,
                        latency_ms=res.latency_ms,
                        payload=body,
                        records=records,
                    )
                )
                total = int(body.get("total") or 0)
                offset += PAGE_SIZE
                if not records or offset >= total:
                    break
            else:
                log.warning("cpcb.page_limit_hit", city=city, pages=MAX_PAGES)

        log.info("cpcb.fetched", pages=len(pages), records=sum(len(p.records) for p in pages))
        return FetchOutcome(pages, requests, latencies, status)
