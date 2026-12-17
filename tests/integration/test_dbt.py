"""Phase 3 acceptance: `dbt build` passes on silver data, AQI matches CPCB rules, the
incremental facts are idempotent, and docs (lineage) generate.

Silver is seeded directly with one full IST day (2026-12-15 = 2026-12-14T18:30Z ..
2026-12-15T18:30Z) so the 16-hour rule can be met.
"""

from urllib.parse import urlparse

import pytest

from vayuflow.transform.dbt_runner import PROJECT_DIR, dbt_env, run_dbt

pytestmark = pytest.mark.integration

RUN = "00000000-0000-0000-0000-000000000001"
HOURS = (
    "generate_series(timestamptz '2026-12-14 19:00+00', timestamptz '2026-12-15 18:00+00', "
    "interval '1 hour')"
)


def seed_silver(pg):
    pg.execute(
        """INSERT INTO silver.station_map
             (source, source_station_id, station_key, source_name, lat, lon, operator,
              match_confidence)
           VALUES ('cpcb', 'Colaba, Mumbai - MPCB', 'colaba-mumbai-mpcb',
                   'Colaba, Mumbai - MPCB', 18.91, 72.814, 'MPCB', 'anchor'),
                  ('cpcb', 'Powai, Mumbai - MPCB', 'powai-mumbai-mpcb',
                   'Powai, Mumbai - MPCB', 19.137, 72.915, 'MPCB', 'anchor'),
                  ('openaq', '101', 'colaba-mumbai-mpcb', 'Colaba, Mumbai - MPCB',
                   18.9102, 72.8142, 'MPCB', 'high'),
                  ('openaq', '102', 'powai-mumbai-mpcb', 'Powai, Mumbai - MPCB',
                   19.137, 72.915, 'MPCB', 'high')"""
    )
    # Concentrations come from OpenAQ. Colaba: PM2.5 45 (SI 75), PM10 100 (SI 100), NO2 40
    # (SI 50) -> AQI 100, prominent PM10. CPCB publishes those same sub-indices (its feed is
    # sub-indices, not concentrations): kept in the fact, never fed to the AQI maths, and
    # cross-checked against ours. Powai: only PM2.5 + PM10 -> fewer than 3 pollutants -> no AQI.
    for key, src, sid, pol, unit, val in [
        ("colaba-mumbai-mpcb", "openaq", "101", "pm25", "ug/m3", 45),
        ("colaba-mumbai-mpcb", "openaq", "101", "pm10", "ug/m3", 100),
        ("colaba-mumbai-mpcb", "openaq", "101", "no2", "ug/m3", 40),
        ("colaba-mumbai-mpcb", "cpcb", "Colaba, Mumbai - MPCB", "pm25", "aqi_subindex", 75),
        ("colaba-mumbai-mpcb", "cpcb", "Colaba, Mumbai - MPCB", "pm10", "aqi_subindex", 100),
        ("colaba-mumbai-mpcb", "cpcb", "Colaba, Mumbai - MPCB", "no2", "aqi_subindex", 50),
        ("powai-mumbai-mpcb", "openaq", "102", "pm25", "ug/m3", 70),
        ("powai-mumbai-mpcb", "openaq", "102", "pm10", "ug/m3", 120),
    ]:
        pg.execute(
            f"""INSERT INTO silver.readings_hourly
                  (station_key, pollutant, observed_hour, source, source_station_id, value,
                   unit, run_id, request_key, ingested_at)
                SELECT %s, %s, h, %s, %s, %s, %s, %s, 'rk', now() FROM {HOURS} AS h""",
            (key, pol, src, sid, val, unit, RUN),
        )
    pg.execute(
        f"""INSERT INTO silver.weather_hourly
              (location_key, observed_hour, temperature_c, relative_humidity_pct,
               boundary_layer_height_m, run_id, request_key, ingested_at)
            SELECT 'om:19.076,72.8777', h, 27, 65, 500, %s, 'rk', now() FROM {HOURS} AS h""",
        (RUN,),
    )


@pytest.fixture()
def dbt(pg, pg_server, tmp_path):
    u = urlparse(pg_server.get_uri())
    env = dbt_env(u.hostname, u.port, u.username, u.password or "", u.path.lstrip("/"))
    flags = ["--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")]
    seed_silver(pg)
    return lambda *args: run_dbt([*args, *flags], env), tmp_path / "target"


def _counts(pg):
    return {
        t: pg.execute(f"SELECT count(*) FROM marts.{t}").fetchone()[0]
        for t in ("fact_readings_hourly", "fact_weather_hourly", "dim_station",
                  "agg_station_aqi_daily", "agg_city_aqi_hourly")
    }  # fmt: skip


def test_dbt_build_aqi_idempotent_and_docs(pg, dbt):
    invoke, target = dbt
    assert invoke("build"), "dbt build failed (see test output for the failing node)"

    rows = pg.execute(
        """SELECT station_key, aqi, aqi_category, prominent_pollutant, is_valid
             FROM marts.agg_station_aqi_daily WHERE aqi_date = '2026-12-15' ORDER BY 1"""
    ).fetchall()
    assert rows == [
        ("colaba-mumbai-mpcb", 100, "Satisfactory", "pm10", True),
        ("powai-mumbai-mpcb", None, None, None, False),
    ]
    # every source kept in the fact; each row joined to its station version
    assert pg.execute(
        "SELECT count(*), count(station_sk) FROM marts.fact_readings_hourly"
    ).fetchone() == (8 * 24, 8 * 24)
    # our AQI agrees with CPCB's published AQI wherever both exist
    assert pg.execute(
        "SELECT count(*), max(abs_diff) FROM marts.fact_aqi_crosscheck WHERE observed_hour >="
        " (SELECT min(observed_hour) FROM marts.fact_readings_hourly) + interval '23 hours'"
    ).fetchone() == (1, 0)
    latest = pg.execute(
        "SELECT station_key, aqi FROM marts.mv_status_latest_aqi ORDER BY 1"
    ).fetchall()
    assert latest == [("colaba-mumbai-mpcb", 100)]

    first = _counts(pg)
    assert invoke("build")  # incremental re-run: nothing new, nothing duplicated
    assert _counts(pg) == first

    assert invoke("docs", "generate")
    assert (target / "manifest.json").exists() and (target / "catalog.json").exists()
    assert PROJECT_DIR.joinpath("dbt_project.yml").exists()
