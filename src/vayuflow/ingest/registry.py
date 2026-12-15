"""Builds the configured sources and their payload contracts from settings."""

from __future__ import annotations

from vayuflow.config import Settings
from vayuflow.ingest import cpcb, openaq, openmeteo
from vayuflow.ingest.base import Source
from vayuflow.logs import get_logger

log = get_logger(__name__)

ALL_SOURCES = ("cpcb", "openaq", "open_meteo")

CONTRACTS: dict[tuple[str, str], frozenset[str]] = {
    ("cpcb", "record"): cpcb.EXPECTED_FIELDS,
    ("openaq", "location"): openaq.EXPECTED_LOCATION_FIELDS,
    ("openaq", "hour"): openaq.EXPECTED_HOUR_FIELDS,
    ("open_meteo", "weather_hour"): openmeteo.EXPECTED_FIELDS,
}


def build_sources(s: Settings, names: list[str] | None = None) -> tuple[list[Source], list[str]]:
    """Return (sources, skipped). A source with no API key is skipped, not fatal."""
    wanted = names or list(ALL_SOURCES)
    out: list[Source] = []
    skipped: list[str] = []
    for name in wanted:
        if name == "cpcb":
            if s.data_gov_in_api_key is None:
                skipped.append(name)
                continue
            out.append(
                cpcb.CpcbSource(
                    s.data_gov_in_api_key.get_secret_value(),
                    s.data_gov_in_resource_id,
                    s.cpcb_city_list,
                )
            )
        elif name == "openaq":
            if s.openaq_api_key is None:
                skipped.append(name)
                continue
            out.append(
                openaq.OpenAQSource(
                    s.openaq_api_key.get_secret_value(),
                    s.aoi_lat,
                    s.aoi_lon,
                    s.aoi_radius_m,
                    s.openaq_lookback_hours,
                    s.openaq_active_within_hours,
                )
            )
        elif name == "open_meteo":
            out.append(openmeteo.OpenMeteoSource(s.aoi_lat, s.aoi_lon, s.open_meteo_lookback_hours))
        else:
            raise ValueError(f"unknown source {name!r}; choose from {ALL_SOURCES}")
    for name in skipped:
        log.warning("source.skipped_no_key", source=name)
    return out, skipped
