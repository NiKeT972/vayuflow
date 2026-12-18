"""completeness_station_hours measures station dropouts, not source staleness."""

from datetime import UTC, datetime, timedelta

import pytest

from vayuflow.quality.checks import SILVER_CHECKS, run_checks

pytestmark = pytest.mark.integration

T = datetime(2026, 12, 17, 11, tzinfo=UTC)  # newest OpenAQ hour
CHECK = next(c for c in SILVER_CHECKS if c.name == "completeness_station_hours")
RUN = "00000000-0000-0000-0000-0000000000c1"


def _put(pg, station, source, hours):
    for h in hours:
        pg.execute(
            """INSERT INTO silver.readings_hourly
                 (station_key, pollutant, observed_hour, source, source_station_id, value,
                  unit, run_id, request_key, ingested_at)
               VALUES (%s, 'pm25', %s, %s, %s, 40, 'µg/m³', %s, 'rk', now())""",
            (station, h, source, station, RUN),
        )


def test_counts_active_stations_in_delivered_hours_only(pg):
    every = [T - timedelta(hours=i) for i in range(48)]
    _put(pg, "a", "openaq", every)  # reports every hour
    _put(pg, "b", "openaq", [h for h in every if h.hour % 2 == 0])  # half the hours
    _put(pg, "c", "openaq", [T - timedelta(hours=60)])  # gone for 60 h: not expected
    # CPCB has no history: only hours the live job ran are "delivered" (here 2; the newer
    # one is inside the 2 h settling margin, so 1 counts)
    _put(pg, "x", "cpcb", [T - timedelta(hours=5), T - timedelta(hours=10)])
    _put(pg, "y", "cpcb", [T - timedelta(hours=5), T - timedelta(hours=10)])

    # as_of well after the data: staleness is freshness's job, not this check's
    (res,) = run_checks(pg, [CHECK], run_id=None, as_of=T + timedelta(hours=5))
    # openaq window = 24 settled hours: a 24 + b 12 of 2 x 24; cpcb 2 of 2 x 1
    assert res.observed == pytest.approx(100 * (24 + 12 + 2) / (48 + 2))
    assert res.passed  # 76% >= 75%


def test_no_data_is_skipped_not_scored(pg):
    # an empty table has no stations to expect; freshness is what flags a silent source
    (res,) = run_checks(pg, [CHECK], run_id=None, as_of=T)
    assert res.observed is None and res.details["skipped"] == "not enough data"
