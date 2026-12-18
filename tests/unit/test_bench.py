"""Bench harness: plan summaries and the comparison table."""

import json

from vayuflow import bench


def test_plan_summary_collects_scans_and_buffers():
    plan = {
        "Execution Time": 12.345, "Planning Time": 0.5,
        "Plan": {"Node Type": "Sort", "Actual Rows": 10, "Shared Hit Blocks": 7,
                 "Shared Read Blocks": 3, "Plans": [
                     {"Node Type": "Bitmap Heap Scan", "Relation Name": "readings_hourly",
                      "Plans": [{"Node Type": "Bitmap Index Scan",
                                 "Index Name": "readings_hourly_hour_idx"}]}]},
    }  # fmt: skip
    s = bench.plan_summary(plan)
    assert s["execution_ms"] == 12.35 and s["rows"] == 10
    assert (s["shared_hit"], s["shared_read"]) == (7, 3)
    assert s["scans"] == [
        "Bitmap Heap Scan on readings_hourly",
        "Bitmap Index Scan (readings_hourly_hour_idx)",
    ]
    assert s["partitions_scanned"] == 1


def test_workload_files_have_descriptions_and_no_stray_percent():
    names = [n for n, _, _ in bench.workload()]
    assert names[0] == "q1_status_latest" and len(names) >= 6
    for _, desc, sql in bench.workload():
        assert desc
        # psycopg treats a bare % as a placeholder; only %(name)s is allowed
        assert "%" not in sql.replace("%(as_of)s", "").replace("%(station)s", "")


def test_compare_table(tmp_path, monkeypatch):
    monkeypatch.setattr(bench, "PERF_DIR", tmp_path)
    q = lambda ms, bufs: {"median_ms": ms, "plan": {"shared_hit": bufs, "shared_read": 0}}  # noqa: E731
    for label, ms, bufs, dbt_s in (("a", 100.0, 900, 30.0), ("b", 10.0, 90, 6.0)):
        (tmp_path / f"{label}.json").write_text(json.dumps({
            "queries": {"q4": q(ms, bufs)}, "dbt_hourly_path": {"seconds": dbt_s}}))  # fmt: skip
    table = bench.compare("a", "b")
    assert "| q4 | 100.0 | 10.0 | 10.0x | 900 -> 90 |" in table
    assert "| dbt hourly path, wall incl. start-up (s) | 30.0 | 6.0 | 5.0x | |" in table
