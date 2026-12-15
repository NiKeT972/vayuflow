"""Failure semantics: source down -> partial; sink down -> failed + raise; schema drift logged."""

import httpx
import pytest

from tests.conftest import RID, cpcb_payload
from vayuflow.ingest.registry import CONTRACTS
from vayuflow.ingest.runner import run_ingest

pytestmark = pytest.mark.integration


def _run(ops, mongo, lake, sources, target_hour):
    with httpx.Client() as client:
        return run_ingest(target_hour=target_hour, sources=sources, contracts=CONTRACTS,
                          client=client, mongo=mongo, lake=lake, ops=ops)  # fmt: skip


def test_cpcb_down_marks_run_partial_and_other_sources_land(
    pg, ops, mongo, lake, sources, mocked_apis, target_hour
):
    mocked_apis.get(f"https://api.data.gov.in/resource/{RID}").mock(
        return_value=httpx.Response(403, json={"error": "Invalid API key"})
    )
    res = _run(ops, mongo, lake, sources, target_hour)

    assert res.status == "partial"
    assert res.failed_sources == ["cpcb"]
    health = dict(pg.execute("SELECT source, ok FROM ops.source_health").fetchall())
    assert health == {"cpcb": False, "openaq": True, "open_meteo": True}
    err = pg.execute("SELECT error FROM ops.source_health WHERE source='cpcb'").fetchone()[0]
    assert "403" in err and "test-key" not in err
    assert lake.count_rows("open_meteo") == 3 and lake.count_rows("cpcb") == 0
    row = pg.execute("SELECT status, error_message FROM ops.pipeline_runs").fetchone()
    assert row == ("partial", "sources failed: cpcb")


def test_all_sources_down_marks_run_failed(pg, ops, mongo, lake, sources, mocked_apis, target_hour):
    for route in mocked_apis.routes:
        route.mock(return_value=httpx.Response(401, json={"detail": "nope"}))
    res = _run(ops, mongo, lake, sources, target_hour)
    assert res.status == "failed"


def test_sink_failure_fails_run_and_raises(pg, ops, mongo, lake, sources, mocked_apis, target_hour):
    class DeadMongo:
        def land(self, *a, **k):
            raise ConnectionError("mongo is down")

    with pytest.raises(ConnectionError):
        _run(ops, DeadMongo(), lake, sources, target_hour)
    status, err = pg.execute("SELECT status, error_message FROM ops.pipeline_runs").fetchone()
    assert status == "failed" and "mongo is down" in err


def test_schema_drift_is_recorded_and_run_continues(
    pg, ops, mongo, lake, sources, mocked_apis, target_hour
):
    payload = cpcb_payload({"aqi_bucket": "Moderate"})
    for r in payload["records"]:
        del r["country"]
    mocked_apis.get(f"https://api.data.gov.in/resource/{RID}").mock(
        return_value=httpx.Response(200, json=payload)
    )
    res = _run(ops, mongo, lake, sources, target_hour)
    assert res.status == "success"
    drift = set(
        pg.execute("SELECT field, change FROM ops.schema_drift WHERE source='cpcb'").fetchall()
    )
    assert drift == {("aqi_bucket", "added"), ("country", "missing")}
