# Always-on hosting

The laptop stack runs the pipeline only while the laptop is awake. A second copy runs on
free services, so the [status page](https://vayuflow.vercel.app) stays current:

| Part | Laptop | Hosted |
|---|---|---|
| Scheduler | Prefect server (`vayuflow serve`) | GitHub Actions cron, Prefect in-process |
| Warehouse | Postgres in Docker, full history | [Supabase](https://supabase.com) free Postgres (Mumbai), last 60 days |
| Bronze | MongoDB + Parquet lake | Parquet lake, kept 7 days as a run artifact |
| Status page | `status-export --deploy` | Same command, after every run |

Both run the same code and CLI. The workflow is
[`.github/workflows/hosted.yml`](../.github/workflows/hosted.yml):

- **Hourly** at :17 (GitHub delays jobs scheduled on the hour): `vayuflow run hourly`.
- **Daily** at 00:40 UTC: `vayuflow run daily`, which re-pulls 48 h, runs the DQ sweep and
  deletes rows older than `RETENTION_DAYS`.
- One run at a time (`concurrency`), so the daily run waits for an hourly run instead of
  racing it on the same rows. Writes are idempotent anyway.
- Off until the repository variable `HOSTED_ENABLED` is `true`.

## Why these choices

- **Free:** Actions minutes are unlimited on a public repo; a run takes 5-7 minutes, almost all
  of it waiting on OpenAQ's rate limit. Supabase's free tier gives a 0.5 GB Postgres in Mumbai. Free
  projects pause after a week without activity; hourly writes keep it awake.
- **60-day retention:** a year of the warehouse is about 1 GB. Sixty days is about 170 MB,
  leaving room for indexes and growth. The laptop keeps the full history for backfills and
  benchmarks. `retention.prune` refuses less than 2 days, so it never deletes what the
  48 h re-pull reloads.
- **No MongoDB:** bronze stays immutable in Parquet, partitioned by source/date/hour. A free
  hosted MongoDB would add a second account and a network hop for a copy nobody queries.
- **Limits, stated plainly:** GitHub may delay or skip scheduled runs under load, and disables
  schedules on a repo with no commits for 60 days. Data.gov.in may refuse requests from
  GitHub's US runners; source failover keeps OpenAQ and Open-Meteo running if it does, and
  the status page shows the source as down.

## Setting it up

1. Create a free Supabase project (region **South Asia (Mumbai)**, Data API off). Under
   **Connect**, copy the **Session pooler** string (port 5432) and put the password in.
   Supabase's direct connection is IPv6-only, which GitHub's runners can't reach, and the
   transaction pooler (port 6543) breaks the prepared statements psycopg and dbt use.
2. From the repo root, copy the keys from `.env` into GitHub secrets, paste the Supabase string
   when asked, and switch the workflow on:
   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts\hosted-setup.ps1
   ```
3. Create the tables and load the last 30 days (about 15 minutes):
   ```powershell
   gh workflow run hosted.yml -f flow=seed
   ```
4. Stop the laptop deploying the page, so two pipelines don't take turns publishing it:
   set `STATUS_EXPORT=false` in `.env`. The laptop pipeline keeps running as before.

To pause hosting: `gh variable set HOSTED_ENABLED --body false`.
