"""The engine comparison must catch real differences and ignore row order and dtypes."""

from datetime import UTC, datetime

import pandas as pd

from vayuflow.bench_engines import compare, to_markdown
from vayuflow.transform.base import SilverOutput

H = datetime(2026, 12, 17, 5, tzinfo=UTC)
COUNTS = {"openaq": {"bronze_rows": 2, "loaded": 2, "quarantined": 0, "duplicates": 0,
                     "reference_rows": 0}}  # fmt: skip


def _out(rows, counts=COUNTS):
    df = pd.DataFrame(rows, columns=["station_key", "pollutant", "observed_hour", "source",
                                     "value", "flags"])  # fmt: skip
    return SilverOutput(df, pd.DataFrame(), pd.DataFrame(), counts)


A = [("k1", "pm25", H, "openaq", 40.0, ["stuck"]), ("k2", "pm10", H, "openaq", 80.0, [])]


def test_same_rows_in_another_order_agree():
    assert compare(_out(A), _out(list(reversed(A)))) == []


def test_dtype_differences_alone_are_not_differences():
    b = _out(A)
    b.readings["observed_hour"] = b.readings["observed_hour"].astype("datetime64[us, UTC]")
    b.readings["station_key"] = b.readings["station_key"].astype("string")
    assert compare(_out(A), b) == []


def test_value_flag_and_count_differences_are_caught():
    b = [("k1", "pm25", H, "openaq", 40.0, []), A[1]]
    assert "1 rows differ" in compare(_out(A), _out(b))[0]
    c = [A[0], ("k2", "pm10", H, "openaq", 80.5, [])]
    assert compare(_out(A), _out(c))
    assert "counts differ" in compare(_out(A), _out(A, {}))[0]


def test_markdown_reports_ratio_agreement_and_unfinished_windows():
    t = [{"engine": e, "days": d, "bronze_rows": 1000, "total_s": s}
         for e, d, s in (("pandas", 7, 2.0), ("spark", 7, 10.0), ("spark", 365, 50.0))]  # fmt: skip
    md = to_markdown({"timings": t, "agreement": {"7": []}, "spark_startup_s": 5.0})
    assert "| 7 d | 1,000 | 2.0 | 10.0 | 5.00x | yes |" in md and "5.0 s" in md
    assert "| 365 d | 1,000 | did not finish | 50.0 | - | - |" in md
