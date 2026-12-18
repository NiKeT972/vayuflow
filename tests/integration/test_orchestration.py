"""Phase 4 acceptance on the embedded Postgres + mocked APIs (no Docker, no keys):

- a CPCB outage gives a `partial` run and an alert;
- MongoDB dying mid-run fails cleanly, alerts, and the retry succeeds;
- a source down 3+ hours alerts once (cooldown);
- a backfill that crashes resumes from its checkpoint;
- the full hourly pipeline (with dbt) runs and records DQ results;
- DQ checks never raise, and alert errors never leak the bot token.
"""

from contextlib import contextmanager
from datetime import datetime, timedelta

import httpx
import pymongo.errors
import pytest

from tests.conftest import RID, dbt_env_from_uri
from vayuflow.flows import steps as st
from vayuflow.ops import health
from vayuflow.ops.alerts import Alerter
from vayuflow.quality.checks import Check, run_checks
from vayuflow.storage import postgres
from vayuflow.transform.dbt_runner import run_dbt

pytestmark = pytest.mark.integration
TOKEN = "123456:SECRET-TOKEN"
TG = f"https://api.telegram.org/bot{TOKEN}/sendMessage"


class FlakyMongo:
    """Raises like a dead mongod for the first `fail_times` landings."""

    def __init__(self, real, fail_times):
        self.real, self.left = real, fail_times

    def land(self, *a, **kw):
        if self.left > 0:
            self.left -= 1
            raise pymongo.errors.ServerSelectionTimeoutError("localhost:27017: connection refused")
        return self.real.land(*a, **kw)


class TestDeps(st.Deps):
    def __init__(self, uri, mongo, lake, sources, tmp_path):
        self.uri, self._mongo, self._lake, self._sources = uri, mongo, lake, sources
        self.tmp = tmp_path

    @contextmanager
    def pg(self):
        with postgres.connect(self.uri) as conn:
            yield conn

    def mongo(self):
        return self._mongo

    def lake(self):
        return self._lake

    def http(self):
        return httpx.Client()

    def sources(self, names=None):
        return [s for s in self._sources if names is None or s.name in names]

    def alerter(self, conn):
        return Alerter(conn, TOKEN, "42", client=httpx.Client())

    def dbt(self, args):
        env = dbt_env_from_uri(self.uri)
        return run_dbt([*args, "--target-path", str(self.tmp / "t"), "--log-path",
                        str(self.tmp / "l")], env)  # fmt: skip

    @property
    def settings(self):  # only lake_root / silver_engine are read
        class S:
            lake_root = str(self._lake.root)
            silver_engine = "pandas"

        return S()


FAST = st.Steps(
    dbt=lambda deps, args: None,
    dq=lambda deps, run_id, sources, fresh: [],
    publish=lambda deps: None,
)


@pytest.fixture()
def deps(pg, pg_server, mongo, lake, sources, mocked_apis, tmp_path):
    mocked_apis.post(TG).mock(return_value=httpx.Response(200, json={"ok": True}))
    return TestDeps(pg_server.get_uri(), mongo, lake, sources, tmp_path)


def _alerts(pg):
    return pg.execute(
        "SELECT alert_key, severity, delivered, suppressed, message FROM ops.alerts ORDER BY id"
    ).fetchall()


def _runs(pg, flow):
    return [r[0] for r in pg.execute(
        "SELECT status FROM ops.pipeline_runs WHERE flow = %s ORDER BY started_at", (flow,)
    ).fetchall()]  # fmt: skip


def test_cpcb_outage_is_partial_and_alerts(pg, deps, mocked_apis, target_hour):
    mocked_apis.get(f"https://api.data.gov.in/resource/{RID}").mock(
        return_value=httpx.Response(503, text="Service Unavailable")
    )
    assert st.run_hourly(deps, target_hour, steps=FAST) == "partial"
    assert _runs(pg, "hourly_pipeline") == ["partial"]
    assert pg.execute("SELECT ok FROM ops.source_health WHERE source = 'cpcb'").fetchone() == (
        False,
    )
    # OpenAQ and weather still loaded
    assert pg.execute("SELECT count(*) FROM silver.readings_hourly").fetchone()[0] > 0
    assert pg.execute("SELECT count(*) FROM silver.weather_hourly").fetchone()[0] == 3
    key, sev, delivered, _, _ = _alerts(pg)[0]
    assert (key, sev, delivered) == ("partial:cpcb", "warn", True)


def test_mongo_down_fails_cleanly_alerts_and_retry_succeeds(pg, deps, mongo, target_hour):
    deps._mongo = FlakyMongo(mongo, fail_times=1)
    with pytest.raises(pymongo.errors.ServerSelectionTimeoutError):
        st.run_hourly(deps, target_hour, steps=FAST, attempt=1, max_attempts=2)
    assert _runs(pg, "hourly_pipeline") == ["failed"]
    assert _runs(pg, "ingest") == ["failed"]  # the ingest run recorded its own failure
    key, sev, delivered, _, msg = _alerts(pg)[-1]
    assert (key, sev, delivered) == ("run_failed:hourly_pipeline", "critical", True)
    assert "in ingest" in msg and "Retrying" in msg

    # the flow retry: Mongo is back
    assert st.run_hourly(deps, target_hour, steps=FAST, attempt=2, max_attempts=2) == "success"
    assert _runs(pg, "hourly_pipeline") == ["failed", "success"]
    assert _alerts(pg)[-1][0] == "recovered:hourly_pipeline"


def test_source_down_three_hours_alerts_once(pg, deps, target_hour):
    ops = postgres.OpsStore(pg)
    for h in range(3):
        rid = ops.start_run("ingest", {})
        ops.record_health(rid, "cpcb", target_hour - timedelta(hours=h), ok=False,
                          http_status=503, requests=1, latency_ms=None, record_count=0)  # fmt: skip
    assert health.sources_down(pg, ["cpcb", "openaq"]) == ["cpcb"]
    alerter = deps.alerter(pg)
    kw = dict(run_id=None, sources=["cpcb"], failed_sources=[], dq=[])
    assert health.evaluate(pg, alerter, **kw) == ["source_down:cpcb"]
    health.evaluate(pg, alerter, **kw)  # an hour later: still down, inside the cooldown
    rows = [(k, d, s) for k, _, d, s, _ in _alerts(pg)]
    assert rows == [("source_down:cpcb", True, False), ("source_down:cpcb", False, True)]


def test_backfill_resumes_after_crash(pg, deps, target_hour):
    start, end = target_hour - timedelta(hours=3), target_hour
    calls = {"n": 0}

    def crashing_ingest(*a, **kw):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("simulated crash in chunk 2")
        return st.step_ingest(*a, **kw)

    crashy = st.Steps(ingest=crashing_ingest, dbt=FAST.dbt, dq=FAST.dq, publish=FAST.publish)
    with pytest.raises(RuntimeError, match="chunk 2"):
        st.run_backfill(deps, start, end, chunk_hours=1, steps=crashy, build_marts=False)
    assert pg.execute("SELECT count(*) FROM ops.backfill_checkpoints").fetchone()[0] == 1

    out = st.run_backfill(deps, start, end, chunk_hours=1, steps=FAST, build_marts=False)
    assert (out["chunks"], out["processed"], out["skipped_done"]) == (3, 2, 1)
    assert pg.execute("SELECT count(*) FROM ops.backfill_checkpoints").fetchone()[0] == 3
    # CPCB has no history API: skipped, not failed
    assert (
        pg.execute("SELECT count(*) FROM ops.source_health WHERE source = 'cpcb'").fetchone()[0]
        == 0
    )
    assert _runs(pg, "backfill") == ["failed", "success"]


def test_backfill_chunk_with_failed_source_is_retried_not_skipped(pg, deps, target_hour):
    """A chunk where a source failed must not be checkpointed, or re-running the same
    backfill would skip it and leave a silent gap (seen live: a DNS failure in one chunk)."""
    start, end = target_hour - timedelta(hours=2), target_hour
    calls = {"n": 0}

    def flaky_ingest(*a, **kw):
        calls["n"] += 1
        res = st.step_ingest(*a, **kw)
        if calls["n"] == 2:
            res.failed_sources = ["openaq"]
        return res

    flaky = st.Steps(ingest=flaky_ingest, dbt=FAST.dbt, dq=FAST.dq, publish=FAST.publish)
    out = st.run_backfill(deps, start, end, chunk_hours=1, steps=flaky, build_marts=False)
    assert [c["failed_sources"] for c in out["incomplete_chunks"]] == [["openaq"]]
    assert pg.execute("SELECT count(*) FROM ops.backfill_checkpoints").fetchone()[0] == 1
    assert _runs(pg, "backfill") == ["partial"]
    assert any(a[0].startswith("partial:backfill:") for a in _alerts(pg))

    again = st.run_backfill(deps, start, end, chunk_hours=1, steps=FAST, build_marts=False)
    assert (again["processed"], again["skipped_done"], again["incomplete_chunks"]) == (1, 1, [])
    assert pg.execute("SELECT count(*) FROM ops.backfill_checkpoints").fetchone()[0] == 2


def test_status_publish_failure_never_changes_the_run(pg, deps, target_hour):
    def broken_publish(_deps):
        raise RuntimeError("vercel down")

    steps = st.Steps(dbt=FAST.dbt, dq=FAST.dq, publish=broken_publish)
    assert st.run_hourly(deps, target_hour, steps=steps) == "success"
    assert _runs(pg, "hourly_pipeline") == ["success"]
    assert not any(a[0].startswith("run_failed") for a in _alerts(pg))


def test_daily_repulls_last_48h_then_summarises(pg, deps):
    out = st.run_daily(deps, steps=FAST)
    assert out["repull_48h"]["status"] == "success"
    (params,) = pg.execute(
        "SELECT params FROM ops.pipeline_runs WHERE flow = 'backfill'"
    ).fetchone()
    start, end = (datetime.fromisoformat(params[k]) for k in ("start", "end"))
    assert end - start == timedelta(hours=st.REPULL_HOURS)
    assert _runs(pg, "daily_rollup") == ["success"]
    assert "48 h re-pull success" in next(a for a in _alerts(pg) if a[0] == "daily_summary")[4]


def test_hourly_full_pipeline_with_dbt_and_dq(pg, deps, target_hour):
    status = st.run_hourly(deps, target_hour)
    results = dict(pg.execute("SELECT check_name, passed FROM ops.dq_results").fetchall())
    # the CPCB fixture is pinned to 2026-12-15 10:00 IST, so it is always stale
    assert results["freshness_cpcb"] is False
    assert results["freshness_openaq"] and results["freshness_open_meteo"]
    for name in (
        "value_range",
        "fact_not_null_keys",
        "fact_ri_station",
        "fact_ri_time",
        "silver_vs_fact_rows",
        "reconciliation_unbalanced",
        "silver_batch_schema",
    ):
        assert results[name], name  # fmt: skip
    assert status == "partial"  # critical freshness breach -> partial + alert
    assert "freshness:freshness_cpcb" in [a[0] for a in _alerts(pg)]


def test_failing_check_is_recorded_not_raised(pg):
    bad = Check("boom", "marts.nope", "critical", "SELECT count(*) FROM marts.nope", "<=", 0)
    ok = Check("one", "x", "warn", "SELECT 1", "<=", 1)
    from vayuflow.ingest.base import utc_now

    res = run_checks(pg, [bad, ok], run_id=None, as_of=utc_now())
    assert [(r.name, r.passed) for r in res] == [("boom", False), ("one", True)]
    assert "UndefinedTable" in res[0].details["error"]


def test_alert_errors_never_leak_token(pg, respx_mock):
    respx_mock.post(TG).mock(side_effect=httpx.ConnectError(f"cannot reach {TG}"))
    a = Alerter(pg, TOKEN, "42", client=httpx.Client())
    assert a.send("k", "warn", "hello") is False
    err = pg.execute("SELECT error FROM ops.alerts").fetchone()[0]
    assert TOKEN not in err and "ConnectError" in err
