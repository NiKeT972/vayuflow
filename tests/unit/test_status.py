"""Status page export: JSON shape helpers and a deploy that never leaks the token."""

import subprocess
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

from structlog.testing import capture_logs

from vayuflow import status


def test_jsonable_utc_iso_and_floats():
    ist = timezone(timedelta(hours=5, minutes=30))
    assert status._jsonable(datetime(2026, 12, 17, 16, 30, tzinfo=ist)) == "2026-12-17T11:00:00Z"
    assert status._jsonable(Decimal("95.2")) == 95.2
    assert status._jsonable("x") == "x"


def test_deploy_failure_redacts_token(monkeypatch, tmp_path):
    token = "tok_SECRET_123"
    monkeypatch.setattr(status.shutil, "which", lambda _: "npx")

    def fake_run(argv, **kw):
        assert kw["env"]["VERCEL_TOKEN"] == token and "shell" not in kw
        return subprocess.CompletedProcess(argv, 1, "", f"Error: bad token {token}")

    monkeypatch.setattr(status.subprocess, "run", fake_run)
    with capture_logs() as logs:
        assert status.deploy(token, tmp_path) is False
    assert token not in repr(logs) and "***" in repr(logs)


def test_deploy_reports_url(monkeypatch, tmp_path):
    monkeypatch.setattr(status.shutil, "which", lambda _: "npx")
    monkeypatch.setattr(status.subprocess, "run", lambda argv, **kw: subprocess.CompletedProcess(
        argv, 0, "Aliased: \"https://vayuflow.vercel.app\" [2s]\n", ""))  # fmt: skip
    with capture_logs() as logs:
        assert status.deploy("t", tmp_path) is True
    assert logs[-1]["url"] == "https://vayuflow.vercel.app"


def test_no_npx_skips(monkeypatch, tmp_path):
    monkeypatch.setattr(status.shutil, "which", lambda _: None)
    assert status.deploy("t", tmp_path) is False


def test_now_param_is_used():
    assert status._jsonable(datetime(2026, 1, 1, tzinfo=UTC)).endswith("Z")
