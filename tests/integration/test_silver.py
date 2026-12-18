"""Phase 2 acceptance: bronze -> silver reconciles, quarantines, and is idempotent.

Runs on the embedded Postgres + mocked APIs from conftest (no Docker, no keys).
"""

import os
from datetime import timedelta

import httpx
import pandas as pd
import pytest

from vayuflow.ingest.registry import CONTRACTS
from vayuflow.ingest.runner import run_ingest
from vayuflow.transform.silver_job import run_silver
from vayuflow.transform.silver_pandas import PandasEngine

pytestmark = pytest.mark.integration


@pytest.fixture()
def bronze(ops, mongo, lake, sources, mocked_apis, target_hour):
    with httpx.Client() as client:
        r = run_ingest(target_hour=target_hour, sources=sources, contracts=CONTRACTS,
                       client=client, mongo=mongo, lake=lake, ops=ops)  # fmt: skip
    assert r.status == "success"
    return target_hour


def _silver(pg, lake, hour, engine=None):
    return run_silver(conn=pg, lake_root=lake.root, start=hour, end=hour + timedelta(hours=1),
                      engine=engine or PandasEngine())  # fmt: skip


def _table_counts(pg):
    q = "SELECT source, count(*) FROM silver.{} GROUP BY 1 ORDER BY 1"
    return {
        "readings": pg.execute(q.format("readings_hourly")).fetchall(),
        "quarantine": pg.execute(q.format("quarantine_readings")).fetchall(),
        "weather": pg.execute("SELECT count(*) FROM silver.weather_hourly").fetchone()[0],
        "map": pg.execute("SELECT count(*) FROM silver.station_map").fetchone()[0],
    }


def test_reconciles_and_quarantines(pg, lake, bronze):
    res = _silver(pg, lake, bronze)
    assert res.status == "success"
    # cpcb: 2 stations x 3 pollutants; NO2 is "NA" -> quarantined
    assert res.counts["cpcb"] == {"bronze_rows": 6, "loaded": 4, "quarantined": 2,
                                  "duplicates": 0, "reference_rows": 0}  # fmt: skip
    # openaq: 3 sensors x 3 h; location 101 has two pm25 sensors -> 3 duplicate rows
    assert res.counts["openaq"] == {"bronze_rows": 9, "loaded": 6, "quarantined": 0,
                                    "duplicates": 3, "reference_rows": 2}  # fmt: skip
    assert res.counts["open_meteo"]["loaded"] == 3

    recon = pg.execute(
        "SELECT source, balanced FROM ops.reconciliation WHERE run_id = %s ORDER BY 1",
        (res.run_id,),
    ).fetchall()
    assert recon == [("cpcb", True), ("open_meteo", True), ("openaq", True)]

    reasons = pg.execute("SELECT DISTINCT reasons FROM silver.quarantine_readings").fetchall()
    assert reasons == [(["missing_value"],)]
    # OpenAQ Colaba is ~30 m from CPCB Colaba with the same name -> same station_key
    keys = pg.execute("SELECT source, station_key FROM silver.station_map ORDER BY 1, 2").fetchall()
    assert ("openaq", "colaba-mumbai-mpcb") in keys
    assert ("openaq", "powai-mumbai-mpcb") in keys
    run = pg.execute(
        "SELECT status, stage_metrics->'silver'->'loaded'->>'readings' FROM ops.pipeline_runs "
        "WHERE run_id = %s", (res.run_id,)
    ).fetchone()  # fmt: skip
    assert run == ("success", "10")


def test_rerun_is_idempotent(pg, lake, bronze):
    _silver(pg, lake, bronze)
    first = _table_counts(pg)
    _silver(pg, lake, bronze)
    assert _table_counts(pg) == first


def test_cpcb_observed_hour_is_utc(pg, lake, bronze):
    _silver(pg, lake, bronze)
    hours = pg.execute(
        "SELECT DISTINCT observed_hour AT TIME ZONE 'UTC' FROM silver.readings_hourly "
        "WHERE source = 'cpcb'"
    ).fetchall()
    assert [h[0].isoformat() for h in hours] == ["2026-12-15T03:00:00"]


@pytest.mark.spark
@pytest.mark.skipif(
    os.environ.get("VAYUFLOW_RUN_SPARK") != "1",
    reason="opt-in: local Spark hangs on bare Windows; run in the Docker spark profile (Phase 7)",
)
def test_spark_matches_pandas(pg, lake, bronze):
    pytest.importorskip("pyspark")
    from vayuflow.transform.silver_spark import SparkEngine

    def run(engine):
        parsed = engine.parse(lake.root, ["cpcb", "openaq", "open_meteo"], bronze,
                              bronze + timedelta(hours=1))  # fmt: skip
        stations = engine.catalogue(parsed)
        keys = {(s.source, s.source_id): f"k-{s.source_id}" for s in stations}
        keys[("openaq", "101")] = keys[("cpcb", "Colaba, Mumbai - MPCB")]
        return engine.finish(parsed, keys, None)

    p, s = run(PandasEngine()), run(SparkEngine())
    assert p.counts == s.counts
    cols = ["station_key", "pollutant", "observed_hour", "source", "value"]
    norm = lambda df: df[cols].sort_values(cols[:4]).reset_index(drop=True)  # noqa: E731
    pd.testing.assert_frame_equal(norm(p.readings), norm(s.readings), check_dtype=False)
    assert sorted(map(sorted, p.readings["flags"])) == sorted(map(sorted, s.readings["flags"]))

    # regression: Spark's collect() gave naive last_seen, which crashed station matching
    def cat(engine):
        parsed = engine.parse(lake.root, ["cpcb", "openaq", "open_meteo"], bronze,
                              bronze + timedelta(hours=1))  # fmt: skip
        return sorted(engine.catalogue(parsed), key=lambda st: (st.source, st.source_id))

    pc, sc = cat(PandasEngine()), cat(SparkEngine())
    assert [(x.source, x.source_id, x.last_seen) for x in pc] == [
        (x.source, x.source_id, x.last_seen) for x in sc
    ]
    assert all(x.last_seen is None or x.last_seen.tzinfo is not None for x in sc)
