# Source verification report (Phase 0)

_Probe run: 2026-12-15 01:26 UTC (06:56 IST). Raw machine output: [`probe_results.json`](probe_results.json). Re-run with `python scripts/probe_sources.py`._

> **Status: partial.** Open-Meteo is fully verified. CPCB (data.gov.in) and OpenAQ both need an API key, and no `.env` exists yet, so the probe skipped them. Their sections below say what has been confirmed without a key and what the probe will measure once the keys are added.

## Summary

| Source | Reachable | Auth | Verified | Notes |
|---|---|---|---|---|
| CPCB via data.gov.in | yes (HTTP 400 `Authorization field missing` without key) | `api-key` query param | resource ID only | Station list, freshness and payload shape pending key |
| OpenAQ v3 | yes (HTTP 401 without key) | `X-API-Key` header | endpoint only | Locations, history depth and completeness pending key |
| Open-Meteo forecast + archive | yes, 616 ms | none | **fully** | All 6 weather variables present with zero nulls, including `boundary_layer_height` |

## 1. CPCB real-time AQI (data.gov.in)

**Confirmed without a key**
- Resource ID `3b01bcb8-0b14-4abf-b6f2-c1bfd384ba69` is the one the catalogue page "Real time Air Quality Index from various locations" links to. Your ID is correct.
- Endpoint: `GET https://api.data.gov.in/resource/{id}?api-key=…&format=json&limit=…&offset=…&filters[city]=Mumbai`.
- The key goes in the **query string**, so any logged URL would leak it. httpx request logging is silenced and the JSON log processor masks `api-key=` values and every configured secret. A unit test covers this.

**What the probe measures once the key is set**
- Pages through every record for each city in `CPCB_CITIES` and records the response metadata (`total`, `updated_date`, …) and the full field list.
- For each station: operator (MPCB/IITM/BMC from the name suffix), lat/lon, the pollutants reported, the `last_update` age and whether it reported within 3 h.
- Duplicates, `NA` values and per-pollutant min/max to set the range checks in Phase 2.

**Known design facts to confirm**
- Each record is one station × pollutant with `min_value / max_value / avg_value` for the **current hour only**. There is no history in this feed. That is why the backfill has to come from OpenAQ, and why hourly ingestion must never miss an hour.
- `last_update` is IST wall-clock text (`dd-mm-yyyy HH:MM:SS`). `parse_cpcb_ts` converts it to UTC, and a unit test asserts 10:00 IST → 04:30 UTC.

## 2. OpenAQ v3

**Confirmed without a key:** `https://api.openaq.org/v3/locations` answers 401 without a key, so auth is enforced as documented.

**Probe plan once the key is set**
- `GET /v3/locations?coordinates=19.0760,72.8777&radius=25000`. 25 km is the API maximum, so it covers Mumbai city and suburbs but only part of Thane and Navi Mumbai. The MMR extension will need a second centre point.
- For each location: provider, owner, sensors (parameter and units), `datetimeFirst` (how far back history goes), `datetimeLast` (freshness).
- For each location active in the last 30 days: `GET /v3/sensors/{pm25_id}/hours` over 30 days, to measure **real hourly completeness**. OpenAQ's CPCB mirror has had long gaps in the past, so this number decides whether OpenAQ can carry the 12-month backfill in Phase 5.
- All calls go through `RateLimiter`, which keeps 1.05 s between calls (under 60/min) and reads `x-ratelimit-remaining` / `x-ratelimit-reset`. It holds before the budget runs out and backs off on 429. Unit tests cover all three behaviours.

## 3. Open-Meteo (verified)

| Check | Result |
|---|---|
| Forecast endpoint, `past_days=2` | 200 in 616 ms, 72 hourly rows, current UTC hour present |
| Variables | `temperature_2m` (°C), `relative_humidity_2m` (%), `wind_speed_10m` (**km/h**), `wind_direction_10m` (°), `precipitation` (mm), `boundary_layer_height` (m) |
| Nulls | 0 for every variable |
| Grid point | 19.0861, 72.8529 (elevation 6 m), about 3 km from the AOI centre. One cell covers the whole city. |
| Archive, 1 year ago (2025-12-15) | 24/24 hours, 0 nulls |
| Archive, 3 days ago and 8 days ago | 24/24 hours, 0 nulls, so there is no ERA5 lag gap for recent backfills |

**Decisions**
- Request `timezone=UTC` so timestamps arrive in UTC (naive ISO strings, documented as UTC) and no conversion is needed.
- Wind speed comes in km/h. Either normalise it to m/s in silver or keep km/h and record the unit in `dim`. **Proposed: m/s** (SI, and what boundary-layer and dispersion literature uses).
- Weather is city-level, not per station: `fact_weather_hourly` has grain = grid point × hour. If you want per-station weather later, request each station's coordinates (Open-Meteo accepts multiple lat/lon in one call).
- Open-Meteo also has a free **Air Quality API** (CAMS model PM2.5/PM10/NO2/O3). That is modelled data, not measured, so it doesn't replace CPCB. It is a useful **failover/sanity-check source** if both CPCB and OpenAQ are down. Proposed as an optional 4th source.

## 4. Station mapping (CPCB ↔ OpenAQ)

The probe writes `docs/station_mapping_proposed.csv` once both keys exist. Matching rules (`src/vayuflow/transform/station_mapping.py`):
- Normalise names by dropping "Mumbai", the operator suffix and punctuation.
- Name score = mean of `token_set_ratio` and `token_sort_ratio`. Using token_set alone scores "Colaba" vs "Navy Nagar-Colaba" as 100.
- Penalty of 1 point per 20 m of distance, plus 30 when the operator suffixes differ. MPCB and IITM sites can sit close together but are separate instruments.
- One-to-one greedy assignment. Confidence levels: **high** (< 300 m and names agree), **medium** (< 300 m but names differ, or names agree at 300 m–1 km), **review** (everything else, for you to check).

## 5. Environment findings (affect later phases)

| Finding | Impact | Action taken / needed |
|---|---|---|
| Avast HTTPS scanning re-signs TLS, so Python (certifi) fails with `CERTIFICATE_VERIFY_FAILED` | Every pip install and API call from Python | `truststore` verifies against the Windows store. Wired into `get_settings()` and behind `USE_OS_TRUSTSTORE`. Docker containers will need the same CA, or Avast's HTTPS scanning excluded for them, in Phase 1. |
| **Docker is not installed** (`docker` not on PATH, no Docker Desktop folder) | Phase 1 needs Postgres, MongoDB and Prefect in Compose | Install Docker Desktop (WSL2 backend) before Phase 1 |
| Python 3.13 is the default; 3.11 and 3.12 are also installed | PySpark, dbt and GE lag on 3.13 | venv pinned to **3.11** (`requires-python >=3.11,<3.13`) |
| Java 17 present | PySpark local mode works | none |
| No IANA tz database on Windows | `zoneinfo("Asia/Kolkata")` failed | added `tzdata` dependency |

## Open questions for you
1. Add `DATA_GOV_IN_API_KEY` and `OPENAQ_API_KEY` to `.env`, then re-run the probe to complete sections 1, 2 and 4.
2. Wind speed in m/s (proposed) or km/h?
3. Add Open-Meteo Air Quality (modelled) as a 4th failover source?
4. MMR scope: Mumbai only for now, or include Navi Mumbai and Thane from the start?
