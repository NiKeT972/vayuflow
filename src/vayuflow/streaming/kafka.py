"""Kafka plumbing for the optional streaming path (``--profile streaming``).

Design
------
Bronze landing stays synchronous and is the source of truth: the batch pipeline never
depends on Kafka. After a page is fully landed (Mongo -> lake -> manifest), the runner also
publishes it to ``<prefix>.bronze.pages``:

* **key = request_key**, so every re-fetch of the same request lands on the same partition
  in order, and the topic is **log-compacted**: Kafka keeps the latest version of every
  page, which makes the topic a complete, replayable copy of bronze.
* the producer is **idempotent** (``enable.idempotence``, ``acks=all``): broker retries
  never write a message twice.
* a failed publish is counted in the run's metrics and logged, never fails the run. The
  next run's lookback overlap re-publishes recent pages; older gaps can be re-sent by a
  replay from the lake.

Consumers commit offsets only **after** their handler succeeds (at-least-once). Handlers
are idempotent (an alert has a cooldown key, a replayed page overwrites its own file), so
a redelivery after a crash does no harm: effectively-once results without transactions.
A message that still fails after retries, or can't be decoded at all, goes to
``<prefix>.bronze.pages.dlq`` with the error in its headers, and the consumer moves on.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from vayuflow.ingest.base import RawPage
from vayuflow.logs import get_logger

log = get_logger(__name__)

SCHEMA_VERSION = 1
MAX_MESSAGE_BYTES = 10 * 1024 * 1024  # a raw OpenAQ page can be a few MB
PAGE_PARTITIONS = 3
DLQ_RETENTION_MS = 14 * 24 * 3600 * 1000


def pages_topic(prefix: str) -> str:
    return f"{prefix}.bronze.pages"


def dlq_topic(prefix: str) -> str:
    return f"{prefix}.bronze.pages.dlq"


# --- message format ------------------------------------------------------------------


@dataclass
class PageMessage:
    page: RawPage
    run_id: str
    ingested_at: datetime


class PoisonMessageError(ValueError):
    """The message can never be processed (bad JSON, unknown schema): DLQ, no retries."""


def encode(page: RawPage, run_id: str, ingested_at: datetime) -> bytes:
    return json.dumps(
        {
            "v": SCHEMA_VERSION,
            "source": page.source,
            "entity": page.entity,
            "endpoint": page.endpoint,
            "params": page.params,
            "target_hour": page.target_hour.isoformat(),
            "http_status": page.http_status,
            "latency_ms": page.latency_ms,
            "payload": page.payload,
            "records": page.records,
            "run_id": run_id,
            "ingested_at": ingested_at.isoformat(),
            "content_hash": page.content_hash,
        },
        separators=(",", ":"),
        default=str,
        ensure_ascii=False,
    ).encode("utf-8")


def decode(value: bytes | None) -> PageMessage:
    try:
        d = json.loads(value or b"")
        if d.get("v") != SCHEMA_VERSION:
            raise PoisonMessageError(f"unsupported schema version {d.get('v')!r}")
        page = RawPage(
            source=d["source"], entity=d["entity"], endpoint=d["endpoint"],
            params=d["params"], target_hour=datetime.fromisoformat(d["target_hour"]),
            http_status=d["http_status"], latency_ms=d["latency_ms"],
            payload=d["payload"], records=d["records"],
        )  # fmt: skip
        return PageMessage(page, d["run_id"], datetime.fromisoformat(d["ingested_at"]))
    except PoisonMessageError:
        raise
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise PoisonMessageError(f"undecodable page message: {type(exc).__name__}: {exc}") from exc


# --- admin ---------------------------------------------------------------------------


def ensure_topics(bootstrap: str, prefix: str, *, timeout: float = 30.0) -> dict[str, str]:
    """Create the topics with explicit settings. Idempotent: existing topics are kept."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    wanted = [
        NewTopic(pages_topic(prefix), num_partitions=PAGE_PARTITIONS, replication_factor=1,
                 config={"cleanup.policy": "compact",
                         "max.message.bytes": str(MAX_MESSAGE_BYTES),
                         "min.cleanable.dirty.ratio": "0.5"}),
        NewTopic(dlq_topic(prefix), num_partitions=1, replication_factor=1,
                 config={"cleanup.policy": "delete", "retention.ms": str(DLQ_RETENTION_MS),
                         "max.message.bytes": str(MAX_MESSAGE_BYTES)}),
    ]  # fmt: skip
    out: dict[str, str] = {}
    for name, fut in admin.create_topics(wanted, request_timeout=timeout).items():
        try:
            fut.result()
            out[name] = "created"
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            out[name] = "exists"
    log.info("stream.topics", **out)
    return out


# --- producer ------------------------------------------------------------------------


class Publisher(Protocol):
    def publish(self, page: RawPage, run_id: str, ingested_at: datetime) -> None: ...
    def close(self) -> dict[str, int]: ...


class PagePublisher:
    """Publishes landed pages. Never raises into the batch path; ``close()`` reports."""

    def __init__(self, bootstrap: str, prefix: str, *, producer: Any = None) -> None:
        self.topic = pages_topic(prefix)
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer({
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,  # implies acks=all, ordered retries per partition
                "acks": "all",
                "compression.type": "zstd",
                "linger.ms": 20,
                "message.max.bytes": MAX_MESSAGE_BYTES,
                "delivery.timeout.ms": 30_000,
            })  # fmt: skip
        self.producer = producer
        self.sent = 0
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            log.warning("stream.publish_failed", error=str(err), key=_key(msg))

    def publish(self, page: RawPage, run_id: str, ingested_at: datetime) -> None:
        value = encode(page, run_id, ingested_at)
        headers = [("source", page.source.encode()), ("entity", page.entity.encode()),
                   ("v", str(SCHEMA_VERSION).encode())]  # fmt: skip
        for _ in range(3):
            try:
                self.producer.produce(self.topic, key=page.request_key.encode(), value=value,
                                      headers=headers, on_delivery=self._on_delivery)  # fmt: skip
                self.sent += 1
                self.producer.poll(0)
                return
            except BufferError:  # local queue full: let it drain, then retry
                self.producer.poll(1.0)
            except Exception as exc:  # e.g. message too large: count it, keep the run going
                self.failed += 1
                log.warning("stream.publish_failed", error=f"{type(exc).__name__}: {exc}",
                            key=page.request_key)  # fmt: skip
                return
        self.failed += 1
        log.warning("stream.publish_failed", error="local queue full", key=page.request_key)

    def close(self, timeout: float = 30.0) -> dict[str, int]:
        left = self.producer.flush(timeout)
        stats = {"sent": self.sent, "delivered": self.delivered,
                 "failed": self.failed + int(left)}  # fmt: skip
        (log.warning if stats["failed"] else log.info)("stream.published", **stats)
        return stats


def make_publisher(settings: Any) -> PagePublisher | None:
    """A publisher when KAFKA_BOOTSTRAP is set and the client is installed, else None."""
    bootstrap = getattr(settings, "kafka_bootstrap", None)
    if not bootstrap:
        return None
    try:
        return PagePublisher(bootstrap, settings.kafka_topic_prefix)
    except Exception as exc:  # missing extra, bad config: the batch path carries on
        log.warning("stream.publisher_unavailable", error=f"{type(exc).__name__}: {exc}")
        return None


def _key(msg: Any) -> str | None:
    try:
        k = msg.key()
        return k.decode() if k else None
    except Exception:
        return None


# --- consumer loop -------------------------------------------------------------------


@dataclass
class ConsumeStats:
    processed: int = 0
    dead_lettered: int = 0
    retried: int = 0
    errors: list[str] = field(default_factory=list)


def consume(
    consumer: Any,
    handler: Callable[[PageMessage], None],
    *,
    dlq: Any,
    dlq_topic_name: str,
    group: str,
    max_attempts: int = 3,
    backoff_s: float = 1.0,
    stop_at_end: bool = False,
    should_stop: Callable[[], bool] = lambda: False,
    poll_s: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
) -> ConsumeStats:
    """Process messages one at a time; commit each offset only after it is handled.

    ``stop_at_end``: return once every assigned partition reports end-of-partition (a
    replay); otherwise run until ``should_stop()``. The consumer must be created with
    ``enable.auto.commit=false`` (and ``enable.partition.eof=true`` for stop_at_end).
    """
    from confluent_kafka import KafkaError

    stats = ConsumeStats()
    at_end: set[tuple[str, int]] = set()
    while not should_stop():
        msg = consumer.poll(poll_s)
        if msg is None:
            continue
        err = msg.error()
        if err is not None:
            if err.code() == KafkaError._PARTITION_EOF:
                at_end.add((msg.topic(), msg.partition()))
                assigned = consumer.assignment()
                if stop_at_end and assigned and len(at_end) >= len(assigned):
                    break
                continue
            if err.fatal():
                raise RuntimeError(f"fatal Kafka error: {err}")
            log.warning("stream.consumer_error", group=group, error=str(err))
            continue
        at_end.discard((msg.topic(), msg.partition()))

        error: str | None = None
        try:
            page_msg = decode(msg.value())
        except PoisonMessageError as exc:
            error = str(exc)
        else:
            for attempt in range(1, max_attempts + 1):
                try:
                    handler(page_msg)
                    error = None
                    break
                except PoisonMessageError as exc:
                    error = str(exc)
                    break
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"[:1000]
                    if attempt < max_attempts:
                        stats.retried += 1
                        sleep(backoff_s * 2 ** (attempt - 1))

        if error is None:
            stats.processed += 1
        else:
            _dead_letter(dlq, dlq_topic_name, msg, group, error)
            stats.dead_lettered += 1
            stats.errors.append(error)
            log.error("stream.dead_lettered", group=group, key=_key(msg), error=error,
                      partition=msg.partition(), offset=msg.offset())  # fmt: skip
        # only now is the message done (handled, or safely parked in the DLQ)
        consumer.commit(message=msg, asynchronous=False)
    return stats


def _dead_letter(dlq: Any, topic: str, msg: Any, group: str, error: str) -> None:
    """Synchronous: if the DLQ write fails we raise, the offset is not committed, and the
    message is redelivered rather than lost."""
    headers = [
        *(msg.headers() or []),
        ("dlq.error", error.encode()[:2000]),
        ("dlq.group", group.encode()),
        ("dlq.origin", f"{msg.topic()}/{msg.partition()}/{msg.offset()}".encode()),
    ]
    failures: list[Any] = []
    dlq.produce(topic, key=msg.key(), value=msg.value(), headers=headers,
                on_delivery=lambda err, _m: failures.append(err) if err else None)  # fmt: skip
    if dlq.flush(15.0) or failures:
        raise RuntimeError(f"could not write to {topic}: {failures or 'timeout'}")


def make_consumer(bootstrap: str, group: str, *, from_beginning: bool = True,
                  eof: bool = False) -> Any:  # fmt: skip
    from confluent_kafka import Consumer

    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "enable.auto.commit": False,  # we commit after handling: at-least-once
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.partition.eof": eof,
        "fetch.message.max.bytes": MAX_MESSAGE_BYTES,
        "max.poll.interval.ms": 600_000,
    })  # fmt: skip


def make_dlq_producer(bootstrap: str) -> Any:
    from confluent_kafka import Producer

    return Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                     "message.max.bytes": MAX_MESSAGE_BYTES})  # fmt: skip


def lag(bootstrap: str, prefix: str, groups: list[str]) -> list[dict[str, Any]]:
    """Per group and partition: committed offset, end offset, and the lag between them."""
    from confluent_kafka import Consumer, TopicPartition

    topic = pages_topic(prefix)
    rows: list[dict[str, Any]] = []
    for group in groups:
        c = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                      "enable.auto.commit": False})  # fmt: skip
        try:
            meta = c.list_topics(topic, timeout=10).topics[topic]
            parts = [TopicPartition(topic, p) for p in sorted(meta.partitions)]
            for tp in c.committed(parts, timeout=10):
                _, high = c.get_watermark_offsets(tp, timeout=10)
                committed = tp.offset if tp.offset >= 0 else None
                rows.append({"group": group, "partition": tp.partition, "committed": committed,
                             "end": high, "lag": high - (committed or 0)})  # fmt: skip
        finally:
            c.close()
    return rows
