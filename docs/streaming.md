# Streaming path (Kafka)

An optional layer, switched on with `docker compose --profile streaming up -d` and
`KAFKA_BOOTSTRAP` in `.env`. The batch pipeline works the same with it off.

```mermaid
flowchart LR
  API[OpenAQ / CPCB / Open-Meteo] --> ING[hourly ingest]
  ING -->|1. land| BR[(bronze: Mongo + Parquet + manifest)]
  ING -->|2. publish| T[[vayuflow.bronze.pages<br/>compacted, key = request_key]]
  T --> SA[spike-alerts consumer] --> AL[ops.alerts / Telegram]
  T --> RP[replay] --> LK[(rebuilt Parquet lake)]
  SA -. poison / repeated failure .-> DLQ[[vayuflow.bronze.pages.dlq]]
  RP -.-> DLQ
```

## Why Kafka here

The sources publish once an hour, so Kafka doesn't make ingestion faster. It earns its
place with three jobs:

1. **Fan-out without coupling.** New consumers subscribe to the topic without touching the
   ingest code or slowing the batch run. The spike-alert consumer is the first one.
2. **Real-time alerts.** A PM2.5 or PM10 hour in CPCB's "Poor" band alerts seconds after the
   page lands. The batch path only notices after silver, dbt and DQ have run.
3. **Replay.** The topic is log-compacted, so Kafka keeps the latest version of every page.
   `vayuflow stream replay` rebuilds the bronze lake from it without one API call. That
   matters because CPCB has no history API: a lost CPCB hour can't be re-fetched, but it
   can be replayed.

## Guarantees and how they're met

| Concern | Choice |
|---|---|
| Batch path must not depend on Kafka | Pages are landed first, then published. A failed publish is counted in `stage_metrics.kafka` and logged; it never changes the run's status (tested). |
| No duplicate writes from producer retries | Idempotent producer (`enable.idempotence`, `acks=all`) |
| Latest version per page, kept forever | Key = `request_key` (same request, same key), `cleanup.policy=compact` |
| Ordering per page | Same key, same partition (3 partitions) |
| Nothing lost if a consumer crashes | Auto-commit off; each offset is committed only after its handler succeeds (at-least-once) |
| Redelivery is harmless | Handlers are idempotent: alerts have a cooldown key, a replayed page overwrites its own file |
| A bad message can't block a partition | Up to 3 attempts with backoff, then the dead-letter topic, with the error, group and origin (`topic/partition/offset`) in headers. Undecodable messages skip the retries. |
| The DLQ write itself fails | Raised before the commit, so the message is redelivered, not dropped |
| Replays and backfills mustn't page anyone | Spike alerts only fire for readings from the last 6 hours |
| Large pages | Up to 10 MB messages, zstd-compressed |

## Running it

```bash
docker compose --profile streaming up -d        # Kafka (KRaft, no ZooKeeper) + stream-alerts
# set KAFKA_BOOTSTRAP=localhost:9092 in .env (the containers use kafka:19092)
vayuflow stream init                             # create the topics (idempotent)
vayuflow run hourly                              # pages now also go to Kafka
vayuflow stream lag                              # spike-alerts lag per partition
vayuflow stream replay --lake-root data/replay/lake
```

To rebuild after losing the lake: replay into `data/lake`, then `vayuflow silver` and
`vayuflow dbt build` for the affected window.

## Tests

- `tests/unit/test_streaming.py`: message format, the consume loop (commit after success,
  retries, DLQ, DLQ failure), spike rules, idempotent replay. No broker needed.
- `tests/integration/test_kafka.py`: against a real broker (CI runs a Kafka service
  container). Replay rebuilds the lake identically, including the newer version of a
  re-fetched page; a corrupt message lands in the DLQ with its origin.
- `tests/integration/test_ingest_failures.py`: every landed page is published, and a broker
  failure never fails the run.

## Limits, honestly

- At this data rate (a few hundred pages an hour) Kafka is far from busy. The design is
  about decoupling and replay, not throughput.
- Single broker, replication factor 1: fine for a laptop, not for production.
- Publishing happens after landing, not in one transaction. A crash between the two can
  leave a page unpublished. OpenAQ's 3-hour lookback re-publishes recent pages on the next
  run; anything else needs re-sending from the lake. A transactional outbox table would close this fully.
