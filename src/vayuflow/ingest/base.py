"""Common types for source connectors.

A connector turns one logical ``target_hour`` into a list of :class:`RawPage` objects:
one per HTTP response, kept exactly as received, plus the record list extracted from it.
The runner lands each page in bronze (MongoDB + Parquet + manifest).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import httpx


def floor_hour(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        raise ValueError("naive datetime: VayuFlow only accepts timezone-aware timestamps")
    return ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso_z(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str, ensure_ascii=False)


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass
class RawPage:
    source: str
    entity: str  # what the records are: 'record', 'location', 'hour', 'weather_hour'
    endpoint: str  # URL without query string or secrets
    params: dict[str, Any]  # request params with secrets removed
    target_hour: datetime
    http_status: int
    latency_ms: int
    payload: Any  # response body exactly as received
    records: list[dict[str, Any]] = field(default_factory=list)

    @property
    def request_key(self) -> str:
        """Deterministic identity of this request for this logical hour.

        Same source + endpoint + params + target_hour -> same key, so a re-run overwrites
        instead of duplicating.
        """
        return sha256(
            canonical_json(
                {
                    "s": self.source,
                    "e": self.endpoint,
                    "p": self.params,
                    "h": iso_z(self.target_hour),
                }
            )
        )[:32]

    @property
    def content_hash(self) -> str:
        return sha256(canonical_json(self.payload))


@dataclass
class FetchOutcome:
    pages: list[RawPage]
    requests: int
    latencies_ms: list[int]
    last_status: int | None

    @property
    def record_count(self) -> int:
        return sum(len(p.records) for p in self.pages if p.entity != "location")

    @property
    def median_latency_ms(self) -> int | None:
        if not self.latencies_ms:
            return None
        return sorted(self.latencies_ms)[len(self.latencies_ms) // 2]


class SourceError(Exception):
    """The source is unreachable or answered with something unusable.

    Caught by the runner: logged to ops.source_health, run marked partial, other sources continue.
    """

    def __init__(self, message: str, *, http_status: int | None = None, requests: int = 0):
        super().__init__(message)
        self.http_status = http_status
        self.requests = requests


class Source(Protocol):
    name: str

    def fetch(self, client: httpx.Client, target_hour: datetime) -> FetchOutcome: ...


@dataclass(frozen=True)
class Drift:
    entity: str
    added: frozenset[str]
    missing: frozenset[str]

    @property
    def any(self) -> bool:
        return bool(self.added or self.missing)


def detect_drift(
    entity: str, records: list[dict[str, Any]], expected: frozenset[str]
) -> Drift | None:
    """Compare observed top-level fields with the contract.

    ``added``: present in any record but not expected. ``missing``: expected but absent from
    every record. Missing fields are a warning, not an error: the run continues.
    """
    if not records:
        return None
    seen: set[str] = set()
    for r in records:
        seen.update(r.keys())
    return Drift(entity, frozenset(seen - expected), frozenset(expected - seen))


def hour_window(target_hour: datetime, lookback_hours: int) -> tuple[datetime, datetime]:
    """[start, end) covering ``lookback_hours`` hours up to and including target_hour."""
    end = floor_hour(target_hour) + timedelta(hours=1)
    return end - timedelta(hours=lookback_hours), end
