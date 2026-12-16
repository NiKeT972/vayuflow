"""Shared HTTP plumbing: timeouts, retries with backoff, rate limiting, latency capture."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import httpx
from tenacity import (
    RetryError,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from vayuflow.ingest.base import SourceError
from vayuflow.ingest.ratelimit import RateLimiter
from vayuflow.logs import get_logger

log = get_logger(__name__)

DEFAULT_TIMEOUT = httpx.Timeout(connect=10.0, read=45.0, write=10.0, pool=10.0)
USER_AGENT = "vayuflow/0.1 (air-quality data pipeline)"


class RetryableStatusError(Exception):
    def __init__(self, status_code: int) -> None:
        super().__init__(f"retryable HTTP status {status_code}")
        self.status_code = status_code


@dataclass
class FetchResult:
    status_code: int
    latency_ms: int
    data: Any
    headers: dict[str, str]
    attempts: int


def _is_retryable(exc: BaseException) -> bool:
    return isinstance(exc, httpx.TransportError | RetryableStatusError)


def make_client(**kwargs: Any) -> httpx.Client:
    return httpx.Client(
        timeout=DEFAULT_TIMEOUT,
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        follow_redirects=True,
        **kwargs,
    )


def get_json(
    client: httpx.Client,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    limiter: RateLimiter | None = None,
    max_attempts: int = 4,
) -> FetchResult:
    """GET a JSON endpoint. Retries transport errors, 429 and 5xx with jittered backoff.

    4xx other than 429 are returned (not raised) so callers can record them in source health.
    """
    attempts = 0

    @retry(
        retry=retry_if_exception(_is_retryable),
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential_jitter(multiplier=2, max=60),
        reraise=True,
    )
    def _do() -> FetchResult:
        nonlocal attempts
        attempts += 1
        if limiter:
            limiter.acquire()
        t0 = time.perf_counter()
        resp = client.get(url, params=params, headers=headers)
        latency = int((time.perf_counter() - t0) * 1000)
        if limiter:
            limiter.update(resp.status_code, resp.headers)
        if resp.status_code == 429 or resp.status_code >= 500:
            # base URL only: query strings can carry API keys (data.gov.in's api-key)
            log.warning("http.retryable", url=url, status=resp.status_code, attempt=attempts)
            raise RetryableStatusError(resp.status_code)
        try:
            data: Any = resp.json()
        except ValueError:
            data = {"_non_json_body": resp.text[:2000]}
        return FetchResult(resp.status_code, latency, data, dict(resp.headers), attempts)

    try:
        return _do()
    except RetryableStatusError as e:  # retries exhausted: the source is down, not the run
        raise SourceError(
            f"{url} still returning HTTP {e.status_code} after {attempts} attempts",
            http_status=e.status_code,
            requests=attempts,
        ) from e
    except RetryError as e:  # pragma: no cover - reraise=True makes this rare
        raise e.last_attempt.exception() from e  # type: ignore[misc]
