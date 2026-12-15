"""Header-aware client-side rate limiter.

OpenAQ v3 free tier: 60 req/min and 2,000 req/hour. The API reports budget in
``x-ratelimit-limit`` / ``x-ratelimit-remaining`` / ``x-ratelimit-reset`` (seconds
until the window resets) and answers 429 when it is exhausted.

The limiter does two things:
1. spaces requests at least ``min_interval`` apart (proactive, never hits 429 in steady state);
2. reads the headers after every response and sleeps until reset when the remaining
   budget drops to ``reserve`` (reactive, handles the hourly window and other clients
   sharing the key).
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from vayuflow.logs import get_logger

log = get_logger(__name__)


def _int_header(headers: Mapping[str, str], name: str) -> int | None:
    raw = headers.get(name)
    if raw is None:
        return None
    try:
        return int(float(raw))
    except ValueError:
        return None


@dataclass
class RateLimiter:
    min_interval: float = 1.05  # a little under 60/min
    reserve: int = 2  # stop this many requests before the server would
    max_sleep: float = 3600.0
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep

    _next_allowed: float = field(default=0.0, init=False)
    _blocked_until: float = field(default=0.0, init=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False)
    remaining: int | None = field(default=None, init=False)

    def acquire(self) -> None:
        with self._lock:
            now = self.clock()
            wait = max(self._next_allowed, self._blocked_until) - now
            if wait > 0:
                if wait > 5:
                    log.info("ratelimit.wait", seconds=round(wait, 1), remaining=self.remaining)
                self.sleep(min(wait, self.max_sleep))
            self._next_allowed = self.clock() + self.min_interval

    def update(self, status_code: int, headers: Mapping[str, str]) -> float:
        """Feed a response back in. Returns how long the next call will be held (s)."""
        h = {k.lower(): v for k, v in headers.items()}
        remaining = _int_header(h, "x-ratelimit-remaining")
        reset = _int_header(h, "x-ratelimit-reset")
        retry_after = _int_header(h, "retry-after")
        self.remaining = remaining

        hold = 0.0
        if status_code == 429:
            hold = float(retry_after or reset or 60)
        elif remaining is not None and remaining <= self.reserve:
            hold = float(reset if reset is not None else 60)

        if hold > 0:
            with self._lock:
                self._blocked_until = max(
                    self._blocked_until, self.clock() + min(hold, self.max_sleep)
                )
            log.warning("ratelimit.hold", status=status_code, remaining=remaining, hold_s=hold)
        return hold
