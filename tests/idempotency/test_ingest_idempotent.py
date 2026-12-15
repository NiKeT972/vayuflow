"""Acceptance test for Phase 1: ingesting the same hour twice creates no duplicates."""

import httpx
import pytest

from vayuflow.ingest.registry import CONTRACTS
from vayuflow.ingest.runner import run_ingest

pytestmark = pytest.mark.integration


def _counts(pg, mongo, lake):
    manifest = pg.execute(
        "SELECT source, count(*), sum(record_count) FROM bronze_meta.ingest_manifest "
        "GROUP BY source ORDER BY source"
    ).fetchall()
    return {
        "manifest": manifest,
        "mongo": {s: mongo.count(s) for s in ("cpcb", "openaq", "open_meteo")},
        "lake_rows": {s: lake.count_rows(s) for s in ("cpcb", "openaq", "open_meteo")},
    }


def test_same_hour_twice_is_idempotent(pg, ops, mongo, lake, sources, mocked_apis, target_hour):
    with httpx.Client() as client:
        kw = dict(target_hour=target_hour, sources=sources, contracts=CONTRACTS,
                  client=client, mongo=mongo, lake=lake, ops=ops)  # fmt: skip
        r1 = run_ingest(**kw)
        first = _counts(pg, mongo, lake)
        r2 = run_ingest(**kw)
        second = _counts(pg, mongo, lake)

    assert r1.status == r2.status == "success"
    assert first == second
    # sanity: something actually landed. cpcb 6 records, openaq 3 sensors x 3 h + 2 locations,
    # open-meteo 3 hours
    assert first["lake_rows"] == {"cpcb": 6, "openaq": 9 + 2, "open_meteo": 3}
    assert first["mongo"] == {"cpcb": 1, "openaq": 1 + 3, "open_meteo": 1}
    # runs are events: two runs recorded, health per source per run
    assert pg.execute("SELECT count(*) FROM ops.pipeline_runs").fetchone()[0] == 2
    assert pg.execute("SELECT count(*) FROM ops.source_health WHERE ok").fetchone()[0] == 6
    # the manifest points at the latest run
    assert {
        row[0]
        for row in pg.execute(
            "SELECT DISTINCT run_id::text FROM bronze_meta.ingest_manifest"
        ).fetchall()
    } == {r2.run_id}
