"""Shared fixtures: embedded Postgres 16 (pgserver), mongomock, a temp lake and
respx-mocked versions of all three APIs, so the whole bronze path runs without Docker or keys.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import httpx
import mongomock
import pytest
import respx

from vayuflow.ingest.base import floor_hour, utc_now
from vayuflow.ingest.cpcb import CpcbSource
from vayuflow.ingest.openaq import OpenAQSource
from vayuflow.ingest.openmeteo import OpenMeteoSource
from vayuflow.ingest.ratelimit import RateLimiter
from vayuflow.storage import postgres
from vayuflow.storage.lake import LakeWriter
from vayuflow.storage.mongo import MongoSink

RID = "3b01bcb8-0b14-4abf-b6f2-c1bfd384ba69"


@pytest.fixture(scope="session")
def pg_server(tmp_path_factory):
    pgserver = pytest.importorskip("pgserver")
    srv = pgserver.get_server(str(tmp_path_factory.mktemp("pg")), cleanup_mode="stop")
    yield srv
    srv.cleanup()


@pytest.fixture()
def pg(pg_server):
    with postgres.connect(pg_server.get_uri()) as conn:
        conn.execute(
            "DROP SCHEMA IF EXISTS ops, bronze_meta, silver, marts, staging, intermediate, "
            "snapshots CASCADE"
        )
        postgres.migrate(conn)
        yield conn


@pytest.fixture()
def ops(pg):
    return postgres.OpsStore(pg)


@pytest.fixture()
def mongo():
    return MongoSink(mongomock.MongoClient(tz_aware=True)["vayuflow_test"])


@pytest.fixture()
def lake(tmp_path: Path):
    return LakeWriter(tmp_path / "lake")


@pytest.fixture()
def target_hour():
    return floor_hour(utc_now()) - timedelta(hours=2)


def cpcb_payload(n_extra_fields: dict | None = None) -> dict:
    recs = []
    for st, lat, lon in [
        ("Colaba, Mumbai - MPCB", "18.910", "72.814"),
        ("Powai, Mumbai - MPCB", "19.137", "72.915"),
    ]:
        for pol, val in [("PM2.5", "61"), ("PM10", "120"), ("NO2", "NA")]:
            r = {
                "country": "India", "state": "Maharashtra", "city": "Mumbai", "station": st,
                "last_update": "15-12-2026 10:00:00", "latitude": lat, "longitude": lon,
                "pollutant_id": pol, "min_value": val, "max_value": val, "avg_value": val,
            }  # fmt: skip
            r.update(n_extra_fields or {})
            recs.append(r)
    return {"title": "Real time Air Quality Index", "total": len(recs), "count": len(recs),
            "limit": "500", "offset": "0", "records": recs}  # fmt: skip


def openaq_locations(now_iso: str) -> dict:
    def loc(i, name, lat, lon, sensors):
        return {
            "id": i, "name": name, "locality": None, "timezone": "Asia/Kolkata",
            "country": {"code": "IN"}, "owner": {"name": "CPCB"}, "provider": {"name": "CPCB"},
            "isMobile": False, "isMonitor": True, "instruments": [], "licenses": [],
            "bounds": [], "distance": 1000.0,
            "sensors": [{"id": s, "parameter": {"name": "pm25", "units": "µg/m³"}}
                        for s in sensors],
            "coordinates": {"latitude": lat, "longitude": lon},
            "datetimeFirst": {"utc": "2018-01-01T00:00:00Z"},
            "datetimeLast": {"utc": now_iso},
        }  # fmt: skip

    return {"meta": {"found": 2}, "results": [
        loc(101, "Colaba, Mumbai - MPCB", 18.9102, 72.8142, [1001, 1002]),
        loc(102, "Powai, Mumbai - MPCB", 19.1376, 72.9151, [1003]),
    ]}  # fmt: skip


def openaq_hours(start, hours: int = 3) -> dict:
    rows = []
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    for h in range(hours):
        t = start + timedelta(hours=h)
        rows.append({
            "value": 40.0 + h, "flagInfo": {"hasFlags": False},
            "parameter": {"name": "pm25", "units": "µg/m³"},
            "period": {"label": "1hour",
                       "datetimeFrom": {"utc": t.strftime(fmt)},
                       "datetimeTo": {"utc": (t + timedelta(hours=1)).strftime(fmt)}},
            "coordinates": None, "summary": None, "coverage": {"percentComplete": 100},
        })  # fmt: skip
    return {"meta": {"found": len(rows)}, "results": rows}


def open_meteo_payload(start, hours: int = 3) -> dict:
    times = [(start + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(hours)]
    vals = lambda v: [v] * hours  # noqa: E731
    return {
        "latitude": 19.086, "longitude": 72.853, "elevation": 6.0, "timezone": "GMT",
        "hourly_units": {"time": "iso8601", "wind_speed_10m": "km/h"},
        "hourly": {"time": times, "temperature_2m": vals(24.1), "relative_humidity_2m": vals(60),
                   "wind_speed_10m": vals(7.2), "wind_direction_10m": vals(270),
                   "precipitation": vals(0.0), "boundary_layer_height": vals(480.0)},
    }  # fmt: skip


@pytest.fixture()
def mocked_apis(target_hour):
    start = target_hour - timedelta(hours=2)
    with respx.mock(assert_all_called=False) as router:
        router.get(f"https://api.data.gov.in/resource/{RID}").mock(
            return_value=httpx.Response(200, json=cpcb_payload())
        )
        router.get("https://api.openaq.org/v3/locations").mock(
            return_value=httpx.Response(
                200, json=openaq_locations(target_hour.strftime("%Y-%m-%dT%H:%M:%SZ"))
            )
        )
        router.get(url__regex=r"https://api\.openaq\.org/v3/sensors/\d+/hours").mock(
            return_value=httpx.Response(200, json=openaq_hours(start))
        )
        router.get("https://api.open-meteo.com/v1/forecast").mock(
            return_value=httpx.Response(200, json=open_meteo_payload(start))
        )
        yield router


@pytest.fixture()
def sources():
    return [
        CpcbSource("test-key-123456", RID, ["Mumbai"]),
        OpenAQSource("oaq-key-123456", 19.076, 72.8777, limiter=RateLimiter(min_interval=0)),
        OpenMeteoSource(19.076, 72.8777),
    ]


def dbt_env_from_uri(uri: str) -> dict[str, str]:
    """dbt env vars for a pgserver URI. libpq's parser handles both TCP (Windows) and the
    Unix-socket form pgserver uses on Linux (``postgresql://u:@/db?host=/tmp/..``), where
    urlparse would give hostname/port = None."""
    from psycopg.conninfo import conninfo_to_dict

    from vayuflow.transform.dbt_runner import dbt_env

    d = conninfo_to_dict(uri)
    return dbt_env(str(d.get("host") or "localhost"), int(d.get("port") or 5432),
                   str(d.get("user") or "postgres"), str(d.get("password") or ""),
                   str(d.get("dbname") or "postgres"))  # fmt: skip
