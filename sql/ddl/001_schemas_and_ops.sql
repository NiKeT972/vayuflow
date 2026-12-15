-- VayuFlow core DDL. Idempotent: safe to re-run (`vayuflow db migrate`).
-- All timestamps are timestamptz and stored in UTC.

CREATE SCHEMA IF NOT EXISTS bronze_meta;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------- ops.pipeline_runs
-- One row per flow run. stage_metrics holds rows read/written per stage, e.g.
-- {"ingest": {"cpcb": {"records": 140, "docs": 1}}, "silver": {...}}
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id         uuid        PRIMARY KEY,
    flow           text        NOT NULL,
    params         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    started_at     timestamptz NOT NULL DEFAULT now(),
    ended_at       timestamptz,
    status         text        NOT NULL DEFAULT 'running'
                   CHECK (status IN ('running', 'success', 'partial', 'failed')),
    stage_metrics  jsonb       NOT NULL DEFAULT '{}'::jsonb,
    error_message  text
);
CREATE INDEX IF NOT EXISTS pipeline_runs_flow_started_idx
    ON ops.pipeline_runs (flow, started_at DESC);

-- ---------------------------------------------------------------- ops.source_health
-- One row per (run, source). target_hour is the logical hour the run was for.
CREATE TABLE IF NOT EXISTS ops.source_health (
    run_id        uuid        NOT NULL REFERENCES ops.pipeline_runs (run_id) ON DELETE CASCADE,
    source        text        NOT NULL,
    target_hour   timestamptz NOT NULL,
    checked_at    timestamptz NOT NULL DEFAULT now(),
    ok            boolean     NOT NULL,
    http_status   integer,
    requests      integer     NOT NULL DEFAULT 0,
    latency_ms    integer,           -- median over the run's requests
    record_count  integer     NOT NULL DEFAULT 0,
    error         text,
    PRIMARY KEY (run_id, source)
);
CREATE INDEX IF NOT EXISTS source_health_source_hour_idx
    ON ops.source_health (source, target_hour DESC);

-- ---------------------------------------------------------------- ops.dq_results (Phase 4)
CREATE TABLE IF NOT EXISTS ops.dq_results (
    id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id         uuid        REFERENCES ops.pipeline_runs (run_id) ON DELETE CASCADE,
    checked_at     timestamptz NOT NULL DEFAULT now(),
    check_name     text        NOT NULL,
    table_name     text        NOT NULL,
    severity       text        NOT NULL DEFAULT 'warn' CHECK (severity IN ('warn', 'critical')),
    passed         boolean     NOT NULL,
    observed_value numeric,
    threshold      numeric,
    details        jsonb
);
CREATE INDEX IF NOT EXISTS dq_results_run_idx ON ops.dq_results (run_id);

-- ---------------------------------------------------------------- ops.schema_drift
-- Fields that appeared in / disappeared from raw payloads vs the expected contract.
CREATE TABLE IF NOT EXISTS ops.schema_drift (
    source       text        NOT NULL,
    entity       text        NOT NULL,     -- e.g. 'record', 'location', 'hour'
    field        text        NOT NULL,
    change       text        NOT NULL CHECK (change IN ('added', 'missing')),
    first_seen   timestamptz NOT NULL DEFAULT now(),
    last_seen    timestamptz NOT NULL DEFAULT now(),
    last_run_id  uuid,
    occurrences  integer     NOT NULL DEFAULT 1,
    PRIMARY KEY (source, entity, field, change)
);

-- ---------------------------------------------------------------- bronze_meta.ingest_manifest
-- Catalogue of every raw response landed in bronze. request_key is a deterministic hash of
-- (source, endpoint, params minus secrets, target_hour), so re-running an hour upserts the
-- same rows instead of adding new ones.
CREATE TABLE IF NOT EXISTS bronze_meta.ingest_manifest (
    source        text        NOT NULL,
    request_key   text        NOT NULL,
    target_hour   timestamptz NOT NULL,
    endpoint      text        NOT NULL,
    params        jsonb       NOT NULL,
    run_id        uuid        NOT NULL,
    ingested_at   timestamptz NOT NULL,
    http_status   integer     NOT NULL,
    record_count  integer     NOT NULL,
    content_hash  text        NOT NULL,
    lake_path     text,
    PRIMARY KEY (source, request_key)
);
CREATE INDEX IF NOT EXISTS ingest_manifest_hour_idx
    ON bronze_meta.ingest_manifest (source, target_hour);
