"""retention.prune deletes old rows everywhere and keeps recent ones."""

from datetime import UTC, datetime, timedelta

import pytest

from vayuflow.retention import prune

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
OLD, NEW = NOW - timedelta(days=61), NOW - timedelta(days=1)


def _run(pg, started):
    return pg.execute(
        """INSERT INTO ops.pipeline_runs (run_id, flow, params, started_at, status)
           VALUES (gen_random_uuid(), 'hourly_pipeline', '{}', %s, 'success') RETURNING run_id""",
        (started,),
    ).fetchone()[0]


def _reading(pg, hour, run_id):
    pg.execute(
        """INSERT INTO silver.readings_hourly
             (station_key, pollutant, observed_hour, source, source_station_id, value,
              unit, run_id, request_key, ingested_at)
           VALUES ('s1', 'pm25', %s, 'openaq', 's1', 40, 'µg/m³', %s, 'rk', now())""",
        (hour, run_id),
    )


def test_prune_deletes_only_rows_past_the_window(pg):
    old_run, new_run = _run(pg, OLD), _run(pg, NEW)
    _reading(pg, OLD, old_run)
    _reading(pg, NEW, new_run)
    pg.execute(
        """INSERT INTO ops.source_health (run_id, source, target_hour, ok, checked_at)
           VALUES (%s, 'openaq', %s, true, %s)""",
        (old_run, OLD, OLD),
    )

    deleted = prune(pg, 60, NOW)

    assert deleted["silver.readings_hourly"] == 1
    assert deleted["ops.pipeline_runs"] == 1
    assert "marts.fact_readings_hourly" not in deleted  # dbt not built: skipped, no error
    hours = [r[0] for r in pg.execute("SELECT observed_hour FROM silver.readings_hourly")]
    assert hours == [NEW]
    # the old run's health row went with it (ON DELETE CASCADE)
    assert pg.execute("SELECT count(*) FROM ops.source_health").fetchone()[0] == 0


def test_prune_refuses_a_window_shorter_than_the_repull(pg):
    with pytest.raises(ValueError):
        prune(pg, 1, NOW)
