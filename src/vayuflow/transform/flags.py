"""Series-level quality flags (need neighbouring hours, so they run after dedupe).

These are *soft*: the row is still loaded, with the flag, so marts and DQ can decide what to
exclude. Thresholds are shared with the Spark engine so both give identical answers.

- stuck: the same value for >= STUCK_MIN_HOURS consecutive hours (a frozen analyser or a
  logger repeating its last value). A missing hour breaks the run.
- spike: value > SPIKE_FACTOR x the median of the previous SPIKE_WINDOW_H hours, and above
  that median by at least SPIKE_FLOOR (so 2 -> 9 ug/m3 at night isn't a "spike").
"""

from __future__ import annotations

from datetime import timedelta

import pandas as pd

SERIES = ["station_key", "pollutant", "source"]
STUCK_MIN_HOURS = 6
SPIKE_FACTOR = 4.0
SPIKE_WINDOW_H = 24
SPIKE_MIN_POINTS = 6
SPIKE_FLOOR: dict[str, float] = {
    "pm25": 50.0, "pm10": 80.0, "no2": 40.0, "so2": 40.0, "co": 2.0, "o3": 50.0, "nh3": 40.0,
}  # fmt: skip
HISTORY_HOURS = max(SPIKE_WINDOW_H, STUCK_MIN_HOURS) + 24


def add_series_flags(batch: pd.DataFrame, history: pd.DataFrame | None = None) -> pd.DataFrame:
    """Append 'stuck'/'spike' to ``batch.flags``. ``history`` = earlier silver rows
    (SERIES + observed_hour + value) so a run that straddles batches is still caught."""
    if batch.empty:
        return batch
    cols = [*SERIES, "observed_hour", "value"]
    b = batch[cols].copy()
    b["_row"] = batch.index
    frames = [b]
    if history is not None and not history.empty:
        h = history[cols].copy()
        # batch wins over history for the same key
        keys = pd.MultiIndex.from_frame(b[[*SERIES, "observed_hour"]])
        h = h[~pd.MultiIndex.from_frame(h[[*SERIES, "observed_hour"]]).isin(keys)]
        h["_row"] = -1
        frames.append(h)
    s = pd.concat(frames, ignore_index=True)
    s["observed_hour"] = pd.to_datetime(s["observed_hour"], utc=True)
    s = s.sort_values([*SERIES, "observed_hour"], kind="mergesort").reset_index(drop=True)

    g = s.groupby(SERIES, sort=False)
    new_run = (s["value"] != g["value"].shift()) | (
        s["observed_hour"] - g["observed_hour"].shift() != timedelta(hours=1)
    )
    s["_run"] = new_run.cumsum()
    stuck = s.groupby("_run")["value"].transform("size") >= STUCK_MIN_HOURS

    roll = (
        s.set_index("observed_hour")
        .groupby(SERIES, sort=False)["value"]
        .rolling(f"{SPIKE_WINDOW_H}h", closed="left")
    )
    med = roll.median().reset_index(drop=True)
    cnt = roll.count().reset_index(drop=True)
    floor = s["pollutant"].map(SPIKE_FLOOR).fillna(50.0)
    spike = (
        (cnt >= SPIKE_MIN_POINTS) & (s["value"] > SPIKE_FACTOR * med) & (s["value"] - med >= floor)
    )

    out = batch.copy()
    hit = s["_row"] >= 0
    for name, mask in (("stuck", stuck), ("spike", spike)):
        rows = s.loc[hit & mask, "_row"]
        for idx in rows:
            out.at[idx, "flags"] = [*out.at[idx, "flags"], name]
    return out
