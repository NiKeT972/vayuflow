-- Phase 4: backfill checkpoints and the alert log. Idempotent.

-- ---------------------------------------------------------------- ops.backfill_checkpoints
-- One row per completed chunk. backfill_id is a hash of (start, end, sources, chunk size),
-- so re-running the same `make backfill` after a crash skips the chunks already done.
CREATE TABLE IF NOT EXISTS ops.backfill_checkpoints (
    backfill_id   text        NOT NULL,
    chunk_start   timestamptz NOT NULL,
    chunk_end     timestamptz NOT NULL,
    params        jsonb       NOT NULL,
    ingest_run_id uuid,
    silver_run_id uuid,
    counts        jsonb       NOT NULL DEFAULT '{}'::jsonb,
    completed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (backfill_id, chunk_start)
);

-- ---------------------------------------------------------------- ops.alerts
-- Every alert raised, delivered or not. Also the cooldown store: the same alert_key is not
-- re-sent within its cooldown, so a source that stays down doesn't page every hour.
CREATE TABLE IF NOT EXISTS ops.alerts (
    id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    alert_key  text        NOT NULL,
    severity   text        NOT NULL CHECK (severity IN ('info', 'warn', 'critical')),
    message    text        NOT NULL,
    run_id     uuid,
    raised_at  timestamptz NOT NULL DEFAULT now(),
    delivered  boolean     NOT NULL,
    suppressed boolean     NOT NULL DEFAULT false,
    error      text
);
CREATE INDEX IF NOT EXISTS alerts_key_time_idx ON ops.alerts (alert_key, raised_at DESC);

-- dq_results: let dataset checks carry a pass band (row-count ratio 0.5-1.5)
ALTER TABLE ops.dq_results ADD COLUMN IF NOT EXISTS threshold_hi numeric;
