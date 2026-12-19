# VayuFlow

**A production-style batch pipeline for Mumbai's air quality.** It ingests three public
sources every hour into a medallion lake and a Postgres star schema, computes CPCB-method
AQI for 30+ stations with dbt, and runs every step with data-quality gates, quarantine, and
observability.

[![ci](https://github.com/NiKeT972/vayuflow/actions/workflows/ci.yml/badge.svg)](https://github.com/NiKeT972/vayuflow/actions/workflows/ci.yml)

- **12 months of real data:** 1.29 M hourly readings from 34 stations.
- **Tuning:** the hourly dbt models dropped from **45 s to 10 s** (4.6x) after making the AQI
  model incremental ([case study](docs/performance_tuning.md)).
- **Status page:** [vayuflow.vercel.app](https://vayuflow.vercel.app) shows live AQI, source
  health and DQ results, served as a static page on Vercel. It stays live without my laptop:
  GitHub Actions runs the pipeline hourly against a free Supabase Postgres in Mumbai
  ([how it's hosted](docs/hosting.md)).

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    A[CPCB via data.gov.in<br/>published AQI sub-indices]
    B[OpenAQ v3<br/>station concentrations]
    C[Open-Meteo<br/>weather]
  end
  subgraph Bronze
    M[(MongoDB<br/>raw payloads)]
    L[(Parquet lake<br/>source/date/hour)]
    F[ingest_manifest]
  end
  subgraph Silver["Silver (Postgres)"]
    S[readings_hourly<br/>conformed units, UTC,<br/>soft flags]
    Q[quarantine_readings]
    SM[station_map<br/>CPCB-anchored identity]
  end
  subgraph Gold["Gold (dbt)"]
    D[dim_station SCD2<br/>dim_time, dim_pollutant]
    FR[fact_readings_hourly]
    AQ[int_station_aqi_hourly<br/>incremental]
    AG[agg_* marts, crosscheck,<br/>mv_status_latest_aqi]
  end
  A & B & C -->|rate-limited, retried| M & L
  L --> S
  S -. failed checks .-> Q
  S --> FR & AQ --> AG
  AG --> SP[status.json → Vercel]
  O[Prefect: hourly / daily / backfill<br/>ops.pipeline_runs, source_health,<br/>dq_results, Telegram alerts] -.-> A & S & Gold
```

| Layer | What's in it | Key properties |
|---|---|---|
| **Bronze** | Raw API payloads in MongoDB and the Parquet lake (`source=/date=/hour=`), plus a manifest per request | Immutable. Re-ingesting an hour overwrites its partition, so it's idempotent. |
| **Silver** | `silver.readings_hourly`: one row per station × pollutant × hour × source, in canonical units, UTC | `ON CONFLICT` upserts. pandera contracts. Rows that fail checks go to quarantine and are never silently dropped. |
| **Gold** | dbt star schema: `dim_station` (SCD2), `dim_time`, `dim_pollutant`, `fact_readings_hourly`, CPCB AQI models, city/station aggregates | 48 dbt tests. Incremental facts. Materialized view for the status page. |

## What makes it data engineering

- **Idempotency everywhere:**
  - natural-key upserts in silver
  - partition overwrite in the lake
  - `delete+insert` incrementals in dbt
  - re-running any hour or backfill window gives the same tables
- **Resumable backfill:** `make backfill START=… END=…` runs in checkpointed 30-day chunks
  (`ops.backfill_checkpoints`). It shares a header-aware rate limiter across 4 worker threads.
- **Source failover:** each source is isolated. A failed source is logged in
  `ops.source_health`, the run is marked `partial` and an alert fires, while the other sources
  still load. One source down for 3+ hours raises a critical alert.
- **Data quality:**
  - 13 checks after every run: freshness, completeness, value range, stuck/spike sensor
    rates, row-count anomaly, referential integrity, bronze→silver reconciliation, schema
    drift, and AQI vs CPCB's published value
  - critical failures mark the run and alert
- **Schema drift:** new or missing payload fields are logged to `ops.schema_drift` against
  per-source contracts.
- **Observability:**
  - `ops.pipeline_runs` records every run with per-stage metrics
  - structured JSON logs, with no secrets and no API keys in URLs
  - Telegram alerts with cooldowns and recovery messages
- **Streaming (optional Kafka):** every landed page is also published to a log-compacted
  topic. Consumers commit offsets only after success, retry, and park bad messages in a
  dead-letter topic. One consumer raises spike alerts within seconds; replay rebuilds the
  bronze lake with no API calls. [Design and guarantees](docs/streaming.md).
- **Late data and recovery:** the daily run re-pulls the last 48 h, so readings published
  late still land within a day. A `pg-backup` service keeps 7 days of nightly, verified
  warehouse dumps ([restore steps](docs/runbook.md#backups-and-restore)).
- **Real-world data problems, found and fixed:**
  - CPCB's feed publishes AQI *sub-indices*, not concentrations. I verified this against
    OpenAQ, so CPCB data now feeds a cross-check mart instead of the AQI maths.
  - Station identity across sources uses name and distance matching. A dead feed is replaced
    by a live one with the same name.

## Quick start

Needs Python 3.11, Docker Desktop and two free API keys (data.gov.in and OpenAQ;
[runbook §1](docs/runbook.md#1-first-time-setup)).

```bash
python -m venv .venv && .venv/Scripts/activate      # Windows; source .venv/bin/activate elsewhere
pip install -e ".[dev]"
cp .env.example .env                                  # then fill in the two API keys
docker compose up -d --wait                           # Postgres, MongoDB, Prefect (~2.5 GB RAM cap)
vayuflow db migrate
vayuflow run hourly                                   # one full ingest → silver → dbt → DQ run
vayuflow serve                                        # schedules: hourly + daily (Prefect UI :4200)
```

| Command (`make` target) | Does |
|---|---|
| `vayuflow run hourly` / `run daily` | One orchestrated run, with retries, run records and alerts |
| `vayuflow backfill --start 2025-12-17 --end 2026-12-16` | Resumable historical load |
| `vayuflow dbt build` | dbt with credentials from `.env` |
| `vayuflow bench --label x --dbt` / `bench-compare a b` | Performance harness ([docs](docs/performance_tuning.md)) |
| `vayuflow status-export [--deploy]` | Write `status.json`, optionally deploy to Vercel |
| `docker compose --profile app up -d` | Run the pipeline itself in a container |

| `vayuflow stream init` / `alerts` / `replay` / `lag` | The Kafka streaming path ([docs](docs/streaming.md)) |
| `docker compose --profile spark run --rm spark bench-engines --engines spark` | Spark silver engine and the pandas-vs-Spark benchmark ([docs](docs/spark.md)) |

Kafka (`--profile streaming`) and Spark (`--profile spark`) are optional profiles. The core
stack runs without them.

## Performance

Measured on 12 months of real data with `vayuflow bench`
([full write-up](docs/performance_tuning.md)):

| | Before | After |
|---|---:|---:|
| Hourly dbt models (total) | 45.3 s | **9.9 s** |
| AQI model (`int_station_aqi_hourly`) | 23.8 s | **2.4 s** |
| Hourly completeness DQ check | 46,304 buffers | **622 buffers** |
| Analyst "worst hours" query | 268 ms | **139 ms** |

## Repository layout

```
src/vayuflow/   ingest/ (sources, HTTP, rate limit) · transform/ (silver, station mapping)
                quality/ (pandera, DQ checks) · flows/ (Prefect) · ops/ (alerts, health)
                storage/ · bench.py · status.py · cli.py
dbt/            staging → intermediate → marts, snapshots, tests
sql/ddl/        idempotent migrations      sql/bench/  benchmark workload
status-page/    static status page (Vercel)
docs/           source report, performance tuning, runbook
tests/          unit · integration (embedded Postgres) · idempotency
```

## Testing and CI

`pytest` runs 101 tests: unit, idempotency, and integration tests against an embedded
Postgres 16 (pgserver) and mongomock. No API keys are needed; the Kafka tests use a
real broker (a CI service container, or `--profile streaming` locally) and skip without one.

GitHub Actions runs:
- pre-commit: ruff, ruff-format and gitleaks
- the full test suite
- a Docker image build

## Data and licences

- Air quality: CPCB (via data.gov.in, Government Open Data Licence – India) and OpenAQ
  (aggregated from CPCB/MPCB/BMC stations).
- Weather: Open-Meteo (CC BY 4.0).

The AQI follows the CPCB National AQI method but is not an official bulletin.
