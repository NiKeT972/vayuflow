"""OpenAQ ingest fetches only AQI pollutant sensors, concurrently, in a stable order."""

from datetime import timedelta

import httpx

from tests.conftest import openaq_hours, openaq_locations
from vayuflow.ingest.openaq import OpenAQSource
from vayuflow.ingest.ratelimit import RateLimiter


def test_skips_non_aqi_sensors_and_keeps_sensor_order(respx_mock, target_hour):
    locs = openaq_locations(target_hour.strftime("%Y-%m-%dT%H:%M:%SZ"))
    locs["results"][0]["sensors"] += [
        {"id": 2001, "parameter": {"name": "temperature", "units": "c"}},
        {"id": 2002, "parameter": {"name": "wind_speed", "units": "m/s"}},
        {"id": 2003, "parameter": {"name": "no2", "units": "µg/m³"}},
    ]
    respx_mock.get("https://api.openaq.org/v3/locations").mock(
        return_value=httpx.Response(200, json=locs)
    )
    hours = respx_mock.get(url__regex=r"https://api\.openaq\.org/v3/sensors/\d+/hours").mock(
        return_value=httpx.Response(200, json=openaq_hours(target_hour - timedelta(hours=2)))
    )
    src = OpenAQSource("k", 19.0, 72.8, workers=4, limiter=RateLimiter(min_interval=0))
    out = src.fetch(httpx.Client(), target_hour)

    fetched = sorted(int(c.request.url.path.split("/")[3]) for c in hours.calls)
    assert fetched == [1001, 1002, 1003, 2003]  # temperature + wind never requested
    order = [p.endpoint.split("/")[-2] for p in out.pages if p.entity == "hour"]
    assert order == ["1001", "1002", "2003", "1003"]  # sensor order, not completion order
