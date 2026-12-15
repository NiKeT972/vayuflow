from datetime import UTC, datetime, timedelta

import pytest

from vayuflow.ingest.base import RawPage, detect_drift, floor_hour, hour_window
from vayuflow.ingest.openmeteo import columnar_to_rows


def _page(params, hour):
    return RawPage("cpcb", "record", "https://x/y", params, hour, 200, 10, {"a": 1})


def test_request_key_is_deterministic_and_hour_scoped():
    h = datetime(2026, 12, 15, 6, tzinfo=UTC)
    a = _page({"offset": 0, "limit": 500}, h)
    b = _page({"limit": 500, "offset": 0}, h)  # param order must not matter
    c = _page({"offset": 0, "limit": 500}, h + timedelta(hours=1))
    assert a.request_key == b.request_key != c.request_key


def test_floor_hour_rejects_naive_and_converts_to_utc():
    with pytest.raises(ValueError):
        floor_hour(datetime(2026, 1, 1, 10, 30))  # noqa: DTZ001
    ist = datetime.fromisoformat("2026-12-15T10:45:00+05:30")
    assert floor_hour(ist) == datetime(2026, 12, 15, 5, tzinfo=UTC)


def test_hour_window_includes_target_hour():
    start, end = hour_window(datetime(2026, 12, 15, 6, 20, tzinfo=UTC), 3)
    assert (start.hour, end.hour) == (4, 7)


def test_columnar_to_rows():
    rows = columnar_to_rows({"time": ["t0", "t1"], "x": [1, 2], "y": [None, 5]})
    assert rows == [{"time": "t0", "x": 1, "y": None}, {"time": "t1", "x": 2, "y": 5}]


def test_detect_drift():
    d = detect_drift("record", [{"a": 1, "new": 2}], frozenset({"a", "b"}))
    assert d.added == {"new"} and d.missing == {"b"} and d.any
    assert detect_drift("record", [], frozenset({"a"})) is None
