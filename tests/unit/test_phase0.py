from datetime import UTC, datetime

from scripts.probe_sources import parse_cpcb_ts

from vayuflow.ingest.ratelimit import RateLimiter
from vayuflow.logs import redact_text
from vayuflow.transform.station_mapping import (
    Confidence,
    Station,
    best_matches,
    haversine_m,
    normalise_name,
    operator_of,
)


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0
        self.slept: list[float] = []

    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.t += s


def test_ratelimiter_spaces_requests():
    c = FakeClock()
    rl = RateLimiter(min_interval=1.0, clock=c.now, sleep=c.sleep)
    rl.acquire()
    rl.acquire()
    assert c.slept == [1.0]


def test_ratelimiter_holds_on_low_remaining_and_429():
    c = FakeClock()
    rl = RateLimiter(min_interval=0.0, reserve=2, clock=c.now, sleep=c.sleep)
    assert rl.update(200, {"X-RateLimit-Remaining": "1", "X-RateLimit-Reset": "30"}) == 30
    rl.acquire()
    assert c.slept == [30.0]
    assert rl.update(429, {"Retry-After": "7"}) == 7
    assert rl.update(200, {"x-ratelimit-remaining": "50", "x-ratelimit-reset": "30"}) == 0


def test_redaction_masks_query_keys_and_known_secrets():
    s = redact_text("GET https://x/y?api-key=abc123&format=json token=zzz", ["supersecret"])
    assert "abc123" not in s and "zzz" not in s
    assert redact_text("value supersecret here", ["supersecret"]) == "value *** here"


def test_cpcb_timestamp_is_ist_converted_to_utc():
    assert parse_cpcb_ts("15-12-2026 10:00:00") == datetime(2026, 12, 15, 4, 30, tzinfo=UTC)
    assert parse_cpcb_ts("garbage") is None


def test_name_normalisation_and_operator():
    assert normalise_name("Bandra Kurla Complex, Mumbai - MPCB") == "bandra kurla complex"
    assert operator_of("Mazgaon, Mumbai - IITM") == "IITM"


def test_haversine_known_distance():
    # ~1 deg of latitude ≈ 111 km
    assert 110_000 < haversine_m(19.0, 72.8, 20.0, 72.8) < 112_000


def test_best_matches_prefers_same_name_and_flags_far():
    cpcb = [
        Station("cpcb", "a", "Colaba, Mumbai - MPCB", 18.9100, 72.8140),
        Station("cpcb", "b", "Powai, Mumbai - MPCB", 19.1375, 72.9150),
    ]
    oaq = [
        Station("openaq", "1", "Colaba, Mumbai - MPCB", 18.9102, 72.8142),  # ~30 m
        Station("openaq", "2", "Navy Nagar-Colaba, Mumbai - IITM", 18.9100, 72.8141),  # ~10 m
        Station("openaq", "3", "Powai", 19.2000, 72.9150),  # ~7 km: out of range
    ]
    m = {x.left.source_id: x for x in best_matches(cpcb, oaq)}
    assert m["a"].right.source_id == "1"
    assert m["a"].confidence == Confidence.HIGH
    assert m["b"].right is None and m["b"].confidence == Confidence.REVIEW


def test_blank_keys_in_env_mean_unset(monkeypatch):
    from vayuflow.config import Settings
    from vayuflow.ingest.registry import build_sources

    monkeypatch.setenv("DATA_GOV_IN_API_KEY", "")
    monkeypatch.setenv("OPENAQ_API_KEY", "  ")
    s = Settings(_env_file=None)
    assert s.data_gov_in_api_key is None and s.openaq_api_key is None
    sources, skipped = build_sources(s)
    assert [x.name for x in sources] == ["open_meteo"] and skipped == ["cpcb", "openaq"]
