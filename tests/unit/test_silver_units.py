"""Phase 2 unit tests: row rules, series flags, station resolution."""

import json
from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from vayuflow.transform import conform as c
from vayuflow.transform.flags import STUCK_MIN_HOURS, add_series_flags
from vayuflow.transform.station_mapping import MapRow, Station, resolve_stations

H0 = datetime(2026, 12, 15, 0, tzinfo=UTC)


def cpcb(**kw):
    base = {"station": "Colaba, Mumbai - MPCB", "last_update": "15-12-2026 10:00:00",
            "latitude": "18.91", "longitude": "72.81", "pollutant_id": "PM2.5",
            "min_value": "50", "max_value": "70", "avg_value": "61"}  # fmt: skip
    return {**base, **kw}


def oaq(value=40.0, units="µg/m³", name="pm25", pct=100, flagged=False):
    return {"value": value, "parameter": {"name": name, "units": units},
            "period": {"datetimeFrom": {"utc": "2026-12-15T04:00:00Z"}},
            "flagInfo": {"hasFlags": flagged}, "coverage": {"percentComplete": pct}}  # fmt: skip


class TestConform:
    def test_cpcb_ist_period_end_to_utc_hour_start(self):
        r = c.parse_cpcb(cpcb())
        # 10:00 IST ends the 09:00-10:00 IST hour = 03:30-04:30 UTC -> floor 04:00, minus 1 h
        assert r["observed_hour"] == datetime(2026, 12, 15, 3, tzinfo=UTC)
        # data.gov.in publishes sub-indices, not concentrations (verified against OpenAQ)
        assert (r["pollutant"], r["value"], r["unit"], r["reasons"]) == (
            "pm25", 61.0, "aqi_subindex", [])  # fmt: skip

    @pytest.mark.parametrize(
        ("kw", "reason"),
        [
            ({"avg_value": "NA"}, "missing_value"),
            ({"avg_value": "abc"}, "unparseable_value"),
            ({"avg_value": "-3", "min_value": "-3"}, "negative_value"),
            ({"avg_value": "5000", "max_value": "5000"}, "above_plausible_max"),
            ({"pollutant_id": "BENZENE"}, "unknown_pollutant"),
            ({"station": ""}, "missing_station"),
            ({"last_update": "2026/12/15"}, "bad_timestamp"),
        ],
    )
    def test_cpcb_hard_rules(self, kw, reason):
        assert reason in c.parse_cpcb(cpcb(**kw))["reasons"]

    def test_cpcb_ozone_alias_and_min_max_flag(self):
        r = c.parse_cpcb(cpcb(pollutant_id="OZONE", avg_value="90"))
        assert r["pollutant"] == "o3" and "avg_outside_min_max" in r["flags"]

    def test_openaq_ppm_co_to_mg_m3_and_soft_flags(self):
        r = c.parse_openaq_hour(oaq(1.0, "ppm", "co", pct=50, flagged=True), {"location_id": 7})
        assert r["value"] == pytest.approx(28.010 / 24.45)
        assert r["unit"] == "mg/m3" and r["source_station_id"] == "7"
        assert set(r["flags"]) == {"low_coverage", "source_flagged"} and r["reasons"] == []

    def test_openaq_ppb_no2_to_ug_m3(self):
        r = c.parse_openaq_hour(oaq(100.0, "ppb", "no2"), {"location_id": 1})
        assert r["value"] == pytest.approx(100 / 1000 * 46.0055 / 24.45 * 1000)

    def test_openaq_ppm_pm_is_unknown_unit(self):
        assert c.parse_openaq_hour(oaq(1.0, "ppm"), {"location_id": 1})["reasons"] == [
            "unknown_unit"
        ]

    def test_open_meteo_range_and_partial(self):
        r = c.parse_open_meteo(
            {"time": "2026-12-15T04:00", "temperature_2m": 99, "relative_humidity_2m": 60},
            {"latitude": 19.076, "longitude": 72.8777},
        )
        assert r["observed_hour"] == datetime(2026, 12, 15, 4, tzinfo=UTC)
        assert r["reasons"] == ["temperature_c_out_of_range"]
        assert r["location_key"] == "om:19.076,72.8777"

    def test_parse_is_total(self):
        assert c.parse_bronze_record("cpcb", "record", "{bad json", None)["reasons"] == [
            "unparseable_payload"
        ]
        assert c.parse_bronze_record("x", "y", json.dumps({}), None)["reasons"] == [
            "unsupported_entity"
        ]


def series(values, start=H0, skip=()):
    rows = [
        {"station_key": "s1", "pollutant": "pm25", "source": "cpcb",
         "observed_hour": start + timedelta(hours=i), "value": v, "flags": []}
        for i, v in enumerate(values) if i not in skip
    ]  # fmt: skip
    return pd.DataFrame(rows)


class TestFlags:
    def test_stuck_after_n_identical_hours(self):
        out = add_series_flags(series([10, *[33.0] * STUCK_MIN_HOURS, 12]))
        assert [("stuck" in f) for f in out["flags"]] == [False, *[True] * STUCK_MIN_HOURS, False]

    def test_gap_breaks_stuck_run(self):
        out = add_series_flags(series([33.0] * (STUCK_MIN_HOURS + 1), skip={3}))
        assert not any("stuck" in f for f in out["flags"])

    def test_stuck_run_straddling_history(self):
        hist = series([33.0] * 4).drop(columns="flags")
        batch = series([33.0, 33.0, 40.0], start=H0 + timedelta(hours=4))
        out = add_series_flags(batch, hist)
        assert [("stuck" in f) for f in out["flags"]] == [True, True, False]

    def test_spike_vs_rolling_median(self):
        out = add_series_flags(series([20, 22, 21, 19, 20, 23, 21, 300, 25]))
        assert [("spike" in f) for f in out["flags"]] == [False] * 7 + [True, False]

    def test_small_absolute_jump_is_not_spike(self):
        out = add_series_flags(series([2, 2.5, 2, 3, 2, 2.2, 2, 11]))
        assert not any("spike" in f for f in out["flags"])


def st(source, sid, name, lat, lon, last_seen=None):
    return Station(source, sid, name, lat, lon, last_seen)


def test_cpcb_subindex_capped_at_500():
    assert c.parse_cpcb(cpcb(avg_value="480", max_value="500"))["reasons"] == []
    assert "above_plausible_max" in c.parse_cpcb(cpcb(avg_value="501", max_value="501"))["reasons"]


def test_openaq_location_keeps_last_seen():
    r = c.parse_openaq_location({"id": 7, "name": "x", "coordinates": {},
                                 "datetimeLast": {"utc": "2026-12-17T10:00:00Z"}})  # fmt: skip
    assert r["last_seen"].isoformat() == "2026-12-17T10:00:00+00:00"


class TestResolveStations:
    def test_anchor_and_high_merge(self):
        rows = resolve_stations(
            [st("cpcb", "Colaba, Mumbai - MPCB", "Colaba, Mumbai - MPCB", 18.910, 72.814),
             st("openaq", "101", "Colaba, Mumbai - MPCB", 18.9102, 72.8142)],
            [],
        )  # fmt: skip
        by = {(r.source, r.source_station_id): r for r in rows}
        assert by[("cpcb", "Colaba, Mumbai - MPCB")].station_key == "colaba-mumbai-mpcb"
        assert by[("openaq", "101")].station_key == "colaba-mumbai-mpcb"
        assert by[("openaq", "101")].match_confidence == "high"

    @pytest.mark.parametrize("live_first", [True, False])
    def test_live_feed_wins_over_retired_duplicate(self, live_first):
        # OpenAQ lists BKC twice: a retired caaqm feed and the live CPCB one, same name+coords
        from datetime import UTC, datetime

        name = "Bandra Kurla Complex, Mumbai - IITM"
        live = st("openaq", "3409328", name, 19.0535, 72.8464, datetime(2026, 12, 17, tzinfo=UTC))
        old = st("openaq", "11602", name, 19.0535, 72.8464, datetime(2024, 3, 1, tzinfo=UTC))
        feeds = [live, old] if live_first else [old, live]
        rows = resolve_stations([st("cpcb", name, name, 19.0535, 72.8464), *feeds], [])
        by = {r.source_station_id: r for r in rows}
        assert by["3409328"].station_key == "bandra-kurla-complex-mumbai-iitm"
        assert by["11602"].station_key == "openaq-11602"

    def test_retired_feed_cannot_take_an_anchor_already_held(self):
        # run 1: live feed merges; run 2: the retired twin is re-resolved and must not merge
        from datetime import UTC, datetime

        name = "Deonar, Mumbai - IITM"
        cp = st("cpcb", name, name, 19.0495, 72.923)
        live = st("openaq", "3409329", name, 19.0495, 72.923, datetime(2026, 12, 17, tzinfo=UTC))
        old = st("openaq", "11604", name, 19.0495, 72.923, datetime(2024, 3, 1, tzinfo=UTC))
        first = resolve_stations([cp, live], [])
        second = resolve_stations([cp, live, old], first)
        o = next(r for r in second if r.source_station_id == "11604")
        assert o.station_key == "openaq-11604" and o.match_confidence == "review"
        assert "already mapped to openaq 3409329" in o.match_reason

    def test_live_feed_takes_over_from_dead_holder_with_shifted_coordinates(self):
        # BKC IITM on real data: the dead feed (exact CPCB coordinates) grabbed the station
        # first; the live feed sits ~1 km away under the identical name and must replace it.
        from datetime import UTC, datetime

        name = "Bandra Kurla Complex, Mumbai - IITM"
        cp = st("cpcb", name, name, 19.053536, 72.84643)
        dead = st("openaq", "11602", name, 19.053536, 72.84643, datetime(2024, 3, 1, tzinfo=UTC))
        live = st("openaq", "3409328", name, 19.0627, 72.84614, datetime(2026, 12, 17, tzinfo=UTC))
        first = resolve_stations([cp, dead], [])
        assert next(r for r in first if r.source_station_id == "11602").station_key == (
            "bandra-kurla-complex-mumbai-iitm")  # fmt: skip
        second = {r.source_station_id: r for r in resolve_stations([cp, dead, live], first)}
        assert second["3409328"].station_key == "bandra-kurla-complex-mumbai-iitm"
        assert second["3409328"].match_reason == "identical name, coordinates < 2 km apart"
        assert second["11602"].station_key == "openaq-11602"
        assert second["11602"].match_reason == "superseded by live openaq 3409328"

    def test_weak_match_keeps_own_key_with_candidate(self):
        rows = resolve_stations(
            [st("cpcb", "Colaba, Mumbai - MPCB", "Colaba, Mumbai - MPCB", 18.910, 72.814),
             st("openaq", "9", "Worli, Mumbai - MPCB", 18.915, 72.814)],
            [],
        )  # fmt: skip
        o = next(r for r in rows if r.source == "openaq")
        assert o.station_key == "openaq-9" and o.match_confidence == "review"
        assert o.candidate_station_key == "colaba-mumbai-mpcb"

    def test_upgrade_when_cpcb_arrives_later_and_sticky_after(self):
        first = resolve_stations([st("openaq", "101", "Colaba, Mumbai - MPCB", 18.9102, 72.8142)],
                                 [])  # fmt: skip
        assert first[0].station_key == "openaq-101"
        cp = st("cpcb", "Colaba, Mumbai - MPCB", "Colaba, Mumbai - MPCB", 18.910, 72.814)
        second = resolve_stations([cp, st("openaq", "101", "Colaba, Mumbai - MPCB", 18.9102,
                                          72.8142)], first)  # fmt: skip
        known = first + second
        upgraded = next(r for r in second if r.source == "openaq")
        assert upgraded.station_key == "colaba-mumbai-mpcb"
        # nothing changes on the next run: unchanged rows aren't re-emitted
        latest = {(r.source, r.source_station_id): r for r in known}
        assert resolve_stations([cp], list(latest.values())) == []

    def test_manual_row_is_never_overridden(self):
        manual = MapRow("openaq", "101", "my-key", "X", 18.9, 72.8, None, "manual")
        cp = st("cpcb", "Colaba, Mumbai - MPCB", "Colaba, Mumbai - MPCB", 18.9, 72.8)
        rows = resolve_stations([cp, st("openaq", "101", "X", 18.9, 72.8)], [manual])
        assert all(r.source != "openaq" for r in rows)
