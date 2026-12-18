-- Phase 5 tuning (docs/performance_tuning.md). Idempotent.

-- Incremental dbt models find "rows loaded since last build" on loaded_at every hour;
-- without this they seq-scan the whole year.
CREATE INDEX IF NOT EXISTS readings_hourly_loaded_at_idx
    ON silver.readings_hourly (loaded_at);

-- Time-window reads (DQ completeness, flag history) only need station/source per hour:
-- a covering index lets them run as index-only scans instead of visiting the heap.
CREATE INDEX IF NOT EXISTS readings_hourly_hour_cov_idx
    ON silver.readings_hourly (observed_hour) INCLUDE (station_key, source);
DROP INDEX IF EXISTS silver.readings_hourly_hour_idx;
