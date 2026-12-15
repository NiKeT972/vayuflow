-- VayuFlow silver layer. Idempotent: safe to re-run (`vayuflow db migrate`).
-- Grain of readings: station x pollutant x observed hour x source. Values are in canonical
-- units (ug/m3; CO in mg/m3, as CPCB reports it). observed_hour = start of the averaging hour, UTC.

-- ---------------------------------------------------------------- silver.station_map
-- One row per station id per source. station_key is the cross-source identity.
-- 'high' and 'manual' rows are sticky; others are re-resolved each run and the readings
-- re-keyed if the answer changes (late-arriving CPCB metadata can upgrade an OpenAQ match).
CREATE TABLE IF NOT EXISTS silver.station_map (
    source                 text        NOT NULL,
    source_station_id      text        NOT NULL,
    station_key            text        NOT NULL,
    source_name            text        NOT NULL,
    lat                    double precision,
    lon                    double precision,
    operator               text,
    match_confidence       text        NOT NULL
                           CHECK (match_confidence IN ('anchor', 'high', 'medium', 'review', 'manual')),
    match_reason           text,
    candidate_station_key  text,         -- best guess for a human to confirm (medium/review)
    distance_m             double precision,
    name_score             double precision,
    first_seen             timestamptz NOT NULL DEFAULT now(),
    last_seen              timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, source_station_id)
);
CREATE INDEX IF NOT EXISTS station_map_key_idx ON silver.station_map (station_key);

-- ---------------------------------------------------------------- silver.readings_hourly
CREATE TABLE IF NOT EXISTS silver.readings_hourly (
    station_key        text             NOT NULL,
    pollutant          text             NOT NULL
                       CHECK (pollutant IN ('pm25', 'pm10', 'no2', 'so2', 'co', 'o3', 'nh3')),
    observed_hour      timestamptz      NOT NULL,
    source             text             NOT NULL,
    source_station_id  text             NOT NULL,
    value              double precision NOT NULL CHECK (value >= 0),
    unit               text             NOT NULL,
    raw_value          text,
    raw_unit           text,
    flags              text[]           NOT NULL DEFAULT '{}',
    run_id             uuid             NOT NULL,
    request_key        text             NOT NULL,
    ingested_at        timestamptz      NOT NULL,
    loaded_at          timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (station_key, pollutant, observed_hour, source)
);
CREATE INDEX IF NOT EXISTS readings_hourly_hour_idx
    ON silver.readings_hourly (observed_hour);
CREATE INDEX IF NOT EXISTS readings_hourly_source_station_idx
    ON silver.readings_hourly (source, source_station_id);

-- ---------------------------------------------------------------- silver.weather_hourly
CREATE TABLE IF NOT EXISTS silver.weather_hourly (
    location_key             text             NOT NULL,
    observed_hour            timestamptz      NOT NULL,
    temperature_c            double precision,
    relative_humidity_pct    double precision,
    wind_speed_kmh           double precision,
    wind_direction_deg       double precision,
    precipitation_mm         double precision,
    boundary_layer_height_m  double precision,
    flags                    text[]           NOT NULL DEFAULT '{}',
    run_id                   uuid             NOT NULL,
    request_key              text             NOT NULL,
    ingested_at              timestamptz      NOT NULL,
    loaded_at                timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (location_key, observed_hour)
);

-- ---------------------------------------------------------------- silver.quarantine_readings
-- Bronze records that failed a hard rule. Kept with the raw payload and every reason, never
-- silently dropped. Keyed on the bronze record, so reprocessing replaces instead of piling up.
CREATE TABLE IF NOT EXISTS silver.quarantine_readings (
    source          text        NOT NULL,
    request_key     text        NOT NULL,
    record_index    integer     NOT NULL,
    entity          text        NOT NULL,
    reasons         text[]      NOT NULL,
    observed_hour   timestamptz,
    source_station_id text,
    pollutant       text,
    raw             jsonb       NOT NULL,
    run_id          uuid        NOT NULL,
    quarantined_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, request_key, record_index)
);
CREATE INDEX IF NOT EXISTS quarantine_reasons_idx ON silver.quarantine_readings USING gin (reasons);

-- ---------------------------------------------------------------- ops.reconciliation
-- bronze_rows = loaded + quarantined + duplicates, per source per silver run.
-- reference_rows (OpenAQ location metadata) feed station_map and are counted separately.
CREATE TABLE IF NOT EXISTS ops.reconciliation (
    run_id          uuid        NOT NULL REFERENCES ops.pipeline_runs (run_id) ON DELETE CASCADE,
    stage           text        NOT NULL,
    source          text        NOT NULL,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    bronze_rows     integer     NOT NULL,
    loaded          integer     NOT NULL,
    quarantined     integer     NOT NULL,
    duplicates      integer     NOT NULL,
    reference_rows  integer     NOT NULL DEFAULT 0,
    balanced        boolean     NOT NULL,
    recorded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stage, source)
);
