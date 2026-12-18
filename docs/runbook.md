# VayuFlow runbook

How to set up, operate and recover the pipeline. All times are stored in UTC; the status page
shows IST.

## 1. First-time setup

1. **API keys** (both free; they go only in `.env`, never in code, chat or logs):
   - **data.gov.in:** sign in at data.gov.in, then *My Account → My Info / API Key*. You need
     an Aadhaar-linked JanParichay login.
   - **OpenAQ v3:** register at explore.openaq.org, then *Account → API Key*.
2. Run `cp .env.example .env` and fill in `DATA_GOV_IN_API_KEY`, `OPENAQ_API_KEY` and
   `POSTGRES_PASSWORD`. If a local Postgres already owns port 5432, set
   `POSTGRES_PORT=5433`.
3. Run `docker compose up -d --wait`, then `vayuflow db migrate` (idempotent; safe to re-run).
4. Run `vayuflow run hourly`. It should end with `"status": "success"` and dbt `PASS=69`.
5. Optional:
   - **Telegram alerts:** set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` (create a bot via
     @BotFather).
   - **Status page:** set `VERCEL_TOKEN` (see §6).

## 2. Running it

| Mode | Command | Notes |
|---|---|---|
| Schedules from the venv | `vayuflow serve` | Hourly at :10. Daily at 01:00 IST: re-pulls the last 48 h to catch late OpenAQ data, then runs DQ and sends the summary. Prefect UI: http://localhost:4200 |
| Schedules in Docker | `docker compose --profile app up -d` | The same flows in the `pipeline` container |
| One run now | `vayuflow run hourly [--hour 2026-12-17T10:00Z]` | Exit code 0 on success or partial |
| History | `vayuflow backfill --start 2025-12-17 --end 2026-12-16` | 30-day chunks, checkpointed, resumable |

Run only one scheduler: either `serve` or the `app` profile, never both.

**Streaming (optional):** `docker compose --profile streaming up -d`, set
`KAFKA_BOOTSTRAP=localhost:9092` in `.env`, then run `vayuflow stream init` once. Ingest
then also publishes every page, and the `stream-alerts` container raises spike alerts.
Check `vayuflow stream lag`: lag that keeps growing means the consumer is stuck or down.
Messages that failed are in `vayuflow.bronze.pages.dlq`, with the reason in the
`dlq.error` header. Design and guarantees: [streaming.md](streaming.md).

## 3. Is it healthy?

Look at the status page or the Prefect UI first. Then query directly:

```sql
-- last runs
SELECT flow, status, started_at, ended_at - started_at AS took, error_message
FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 10;

-- source health, last 24 h
SELECT source, count(*) FILTER (WHERE ok) AS ok, count(*) AS runs, max(checked_at) AS last
FROM ops.source_health WHERE checked_at > now() - interval '24 hours' GROUP BY 1;

-- failed DQ checks, latest run
SELECT check_name, severity, observed_value, threshold FROM ops.dq_results
WHERE run_id = (SELECT run_id FROM ops.dq_results ORDER BY checked_at DESC LIMIT 1)
  AND NOT passed;

-- what was quarantined and why
SELECT source, reasons, count(*) FROM silver.quarantine_readings
WHERE quarantined_at > now() - interval '24 hours' GROUP BY 1, 2 ORDER BY 3 DESC;
```

## 4. Alert playbooks

| Alert key | Meaning | What to do |
|---|---|---|
| `partial:<sources>` (warn) | One or more sources failed this hour; the rest loaded | Usually transient (rate limit, DNS, upstream 5xx). Check `ops.source_health.error`. The next hour retries automatically. |
| `source_down:<source>` (critical) | Down for 3+ consecutive hours | 1. Call the API by hand, e.g. `python scripts/probe_sources.py`. <br>2. Check that the key hasn't expired or been revoked. <br>3. Check `ops.schema_drift` for a changed payload. <br>4. Once it's back, backfill the gap: `vayuflow backfill --start <first missing day> --end <today>`. |
| `freshness:<check>` (critical) | Newest data is older than the threshold | The source may be up but stale upstream (CPCB often lags 1–2 h), or the scheduler stopped. Check that `serve` is running and the last `pipeline_runs` rows are recent. |
| `dq_critical:<checks>` (critical) | A critical DQ check failed; the run is `partial` | Read `ops.dq_results.details`. For `reconciliation_unbalanced`, compare bronze `ingest_manifest` counts with silver plus quarantine for that run. For `fact_ri_*`, re-run `vayuflow dbt build`. |
| `run_failed:<flow>` (critical) | A run crashed (after retries) | `error_message` in `ops.pipeline_runs` names the stage. Fix the cause, then re-run that hour. Re-runs are idempotent. |
| `recovered:<flow>` (info) | A retry succeeded | Nothing to do. |

**`completeness_station_hours` below 75%** (warn) means stations are dropping out:
- **What it measures:** per source, of the stations seen in the last 48 h, how many reported
  in each hour the source delivered. It covers the 24 settled hours before that source's
  newest hour; the newest 2 hours are still filling in.
- **What it ignores:** a stale or silent source. That's freshness's and source_health's job,
  so it no longer fails just because the laptop was off.
- **Typical values:** on 12 months of real data, OpenAQ's median is 94% and 75% sits around
  the 20th percentile, so the warning marks a genuinely bad day.
- **What to do:** check which stations are missing. Stations offline for more than 6 hours
  show as *offline* on the status page.

## 5. Re-running and repairing

- **Re-run one hour:** `vayuflow run hourly --hour 2026-12-17T10:00Z`. The bronze partition
  is overwritten, silver is upserted and dbt is incremental, so nothing duplicates.
- **Re-run a range:** `vayuflow backfill --start … --end …`. Finished chunks are skipped by
  checkpoint; failed chunks re-run.
- **A station was mapped wrongly:**
  1. Fix the row in `silver.station_map`; it's the CPCB-anchored identity table.
  2. Re-run silver for an affected hour. Silver re-keys that station's readings and bumps
     their `loaded_at`.
  3. Run `vayuflow dbt build`. The incremental fact removes the old-key twins.
- **dbt tables drifted or need a clean rebuild:**
  `vayuflow dbt build --full-refresh --select int_station_aqi_hourly+ fact_readings_hourly+`.
  On 12 months of data this takes about 1 minute.
- **Schema changes:** add a new file under `sql/ddl/` (numbered, idempotent), then run
  `vayuflow db migrate`.
- **Late data:** the hourly run looks back 3 h. The daily run re-pulls the last 48 h, so a
  reading OpenAQ publishes late lands within a day. It shows up as a `backfill` run in
  `ops.pipeline_runs`.

### Backups and restore

- **What runs:** the `pg-backup` service (part of the core stack) writes a compressed
  `pg_dump` to `./backups/` when it starts and then every 24 h. It keeps 7 days of dumps
  (`BACKUP_KEEP_DAYS`), and older dumps in that folder are rotated out automatically.
  12 months of data is about 24 MB per dump.
- **Take one now:** `make backup-now`.
- **Check a dump is readable:**
  `docker compose exec pg-backup pg_restore --list /backups/<file>.dump`.
- **Restore** (stop `serve` first; this replaces the warehouse's tables with the dump's):
  ```bash
  docker compose exec pg-backup pg_restore --clean --if-exists --no-owner \
      -d vayuflow /backups/<file>.dump
  vayuflow dbt build   # optional: re-derive marts and re-check tests
  ```
- **Not covered:** the bronze Parquet lake and MongoDB aren't in the dump. They can be
  re-created from source with `vayuflow backfill` (about 2 h for 12 months).

## 6. Status page (Vercel)

- After every hourly run the pipeline writes `status-page/public/status.json` (aggregates
  only; no hosts, keys or raw errors).
- **One-time setup:**
  1. Create a free Vercel account and a token (*Account Settings → Tokens*). Put it in `.env`
     as `VERCEL_TOKEN`.
  2. Run `vayuflow status-export --deploy` once. It creates the Vercel project from
     `status-page/` (needs Node.js for `npx`).
- **After that:** each hourly run redeploys, which is about 24 deploys a day, within the
  Hobby plan limit. To stop this, clear `VERCEL_TOKEN` and deploy by hand with
  `make status-deploy`.
- **Preview locally:** `make status-preview`, then open http://127.0.0.1:8765.
- A failed export or deploy only logs a warning. The page never fails a pipeline run.
- **Hosted copy:** once [hosting](hosting.md) is on, the page is deployed by GitHub Actions.
  Set `STATUS_EXPORT=false` on the laptop. A hosted run's log is under *Actions → hosted*;
  a failed run there shows a red cross in the repo and, if Telegram is set, an alert.
  Re-run one by hand: `gh workflow run hosted.yml -f flow=hourly`.

## 7. Known environment issues

| Symptom | Cause | Fix |
|---|---|---|
| `CERTIFICATE_VERIFY_FAILED` from the APIs or `pip` | Antivirus HTTPS scanning (e.g. Avast) re-signs TLS | Keep `USE_OS_TRUSTSTORE=true` (the venv then trusts the Windows store). For the Docker image, pass the antivirus root CA as a build secret: `docker build --secret id=extra_ca,src=root.pem .` |
| Postgres connection refused | Docker Desktop not running, or a port clash with a native Postgres on 5432 | Start Docker Desktop and run `docker compose up -d --wait`; use `POSTGRES_PORT=5433` |
| Data appears hours "in the future" or the hourly run fetches nothing | PC clock out of sync | Windows *Settings → Time → Sync now* |
| `ConnectionResetError [WinError 10054]` tracebacks at exit | Prefect client and asyncio on Windows closing sockets | Harmless noise; the run status is what counts |
| OpenAQ `429` | Hourly request quota (2,000/h) | The rate limiter backs off on its own. Backfills pause and resume. |
| Kafka consumer logs `SESSTMOUT` / `REQTMOUT` after the laptop sleeps | The broker dropped the consumer's session while the machine slept | Nothing to do: it rejoins the group and resumes from its last committed offset |
| Spark silver hangs on bare Windows | Local PySpark/Hadoop on Windows | Use the default pandas engine, or run Spark in Docker: `docker compose --profile spark run --rm spark silver --engine spark --start ... --end ...` |
| A Spark run exits with code 137 | The container hit its memory limit (3.5 GB) | Use a smaller window (silver runs in 30-day chunks anyway), or raise `SPARK_DRIVER_MEMORY` and the container limit together |

## 8. Resource budget

Core stack limits: Postgres 1 GB, MongoDB 1 GB, Prefect 512 MB, pg-backup 128 MB. The optional `pipeline`
container is 1.5 GB. The streaming profile adds Kafka (1 GB, 384 MB heap) and the
stream-alerts consumer (256 MB). The spark profile runs one on-demand container capped at
4 CPUs and 3.5 GB. Everything stays under 8 GB, with Kafka and Spark off by
default.

Disk: about 425 MB per year of silver readings, a similar amount for the fact table, plus the
Parquet lake.
