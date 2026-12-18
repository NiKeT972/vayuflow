"""The two consumers of the bronze page topic.

* :class:`SpikeAlerts` (group ``spike-alerts``, long-running): raises an alert the moment a
  page carries an hourly PM2.5/PM10 concentration in CPCB's "Poor" band or worse, instead
  of waiting for the next batch run's marts. Only recent hours alert, so a replay or a
  backfill flowing through the topic never pages anyone about last March.
* :class:`Replayer` (a fresh group per run, stops at the end of the log): rebuilds the
  bronze lake from the compacted topic, without calling any API. Silver and dbt then
  rebuild everything downstream from that lake.

Both are idempotent, which is what makes at-least-once delivery safe.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from vayuflow.ingest.base import canonical_json, utc_now
from vayuflow.logs import get_logger
from vayuflow.ops.alerts import Alerter
from vayuflow.storage.lake import LakeWriter
from vayuflow.streaming.kafka import PageMessage
from vayuflow.transform.conform import parse_bronze_record

log = get_logger(__name__)
IST = ZoneInfo("Asia/Kolkata")

# Hourly concentration (ug/m3) at which CPCB's National AQI enters "Poor" (sub-index 201).
# The official bands are on 24 h means; a single hour this high is an early warning, which
# is exactly what this consumer is for. The batch AQI remains the authoritative figure.
SPIKE_LIMITS: dict[str, float] = {"pm25": 91.0, "pm10": 251.0}
RECENT = timedelta(hours=6)  # older readings (replays, backfills, late data) don't alert
COOLDOWN = timedelta(hours=6)  # one alert per station and pollutant per 6 h
LABEL = {"pm25": "PM2.5", "pm10": "PM10"}


class SpikeAlerts:
    def __init__(
        self,
        alerter: Alerter,
        *,
        station_names: dict[tuple[str, str], str] | None = None,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self.alerter = alerter
        self.names = station_names or {}
        self.now = now
        self.raised = 0

    def __call__(self, msg: PageMessage) -> None:
        page = msg.page
        if page.entity != "hour":  # only OpenAQ hourly concentrations; CPCB is sub-indices
            return
        params = canonical_json(page.params)
        cutoff = self.now() - RECENT
        worst: dict[tuple[str, str], tuple[float, datetime]] = {}
        for rec in page.records:
            row = parse_bronze_record(page.source, page.entity, canonical_json(rec), params)
            pol, value, hour = row["pollutant"], row["value"], row["observed_hour"]
            if row["reasons"] or pol not in SPIKE_LIMITS or value is None or hour is None:
                continue
            if value < SPIKE_LIMITS[pol] or hour < cutoff:
                continue
            key = (str(row["source_station_id"]), pol)
            if key not in worst or value > worst[key][0]:
                worst[key] = (value, hour)
        for (station_id, pol), (value, hour) in worst.items():
            name = self.names.get((page.source, station_id), f"{page.source} station {station_id}")
            end_ist = (hour + timedelta(hours=1)).astimezone(IST)
            text = (
                f"{LABEL[pol]} spike: {value:.0f} ug/m3 at {name} in the hour to "
                f"{end_ist:%H:%M} IST (Poor starts at {SPIKE_LIMITS[pol]:.0f}). "
                "Seen on the stream; the batch AQI follows on the next run."
            )
            self.alerter.send(f"spike:{page.source}:{station_id}:{pol}", "warning", text,
                              run_id=msg.run_id, cooldown=COOLDOWN)  # fmt: skip
            self.raised += 1


def station_names(conn: Any) -> dict[tuple[str, str], str]:
    """(source, source_station_id) -> display name, from silver's station map."""
    try:
        rows = conn.execute(
            "SELECT source, source_station_id, source_name FROM silver.station_map"
        ).fetchall()
    except Exception:  # fresh database: alerts fall back to ids
        conn.rollback()
        return {}
    return {(s, str(i)): n for s, i, n in rows if n}


class Replayer:
    """Re-lands each page into a lake. Same request_key -> same file, so it is idempotent."""

    def __init__(self, lake_root: str | Path) -> None:
        self.lake = LakeWriter(lake_root)
        self.pages = 0
        self.records = 0
        self.hours: set[tuple[str, datetime]] = set()

    def __call__(self, msg: PageMessage) -> None:
        page = msg.page
        self.lake.write(page, msg.run_id, msg.ingested_at)
        self.pages += 1
        self.records += len(page.records)
        self.hours.add((page.source, page.target_hour.astimezone(UTC)))
