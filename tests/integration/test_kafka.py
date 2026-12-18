"""Against a real broker: publish -> compacted topic -> replay rebuilds bronze; DLQ works.

Needs Kafka (docker compose --profile streaming up -d kafka, or CI's service container).
Each test uses its own topic prefix, so runs never see each other's messages.
"""

import os
import socket
import uuid
from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest

from vayuflow.ingest.base import RawPage
from vayuflow.storage.lake import LakeWriter
from vayuflow.streaming import kafka
from vayuflow.streaming.handlers import Replayer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


def _reachable() -> bool:
    host, _, port = BOOTSTRAP.partition(":")
    try:
        with socket.create_connection((host, int(port or 9092)), timeout=2):
            return True
    except OSError:
        return False


pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(not _reachable(), reason=f"no Kafka broker at {BOOTSTRAP}"),
]
NOW = datetime(2026, 12, 18, 6, 5, tzinfo=UTC)


@pytest.fixture()
def prefix():
    p = f"test{uuid.uuid4().hex[:8]}"
    kafka.ensure_topics(BOOTSTRAP, p)
    return p


def _pages(n):
    return [
        RawPage(
            source="openaq",
            entity="hour",
            endpoint="https://api.openaq.org/v3/x",
            params={"location_id": i},
            target_hour=datetime(2026, 12, 18, i % 3, tzinfo=UTC),
            http_status=200,
            latency_ms=90,
            payload={"results": [{"value": i}]},
            records=[{"value": i, "n": "x" * 50}],
        )
        for i in range(n)
    ]


def _replay(prefix, root):
    group = f"replay-{uuid.uuid4().hex[:6]}"
    c = kafka.make_consumer(BOOTSTRAP, group, from_beginning=True, eof=True)
    c.subscribe([kafka.pages_topic(prefix)])
    r = Replayer(root)
    try:
        stats = kafka.consume(c, r, dlq=kafka.make_dlq_producer(BOOTSTRAP),
                              dlq_topic_name=kafka.dlq_topic(prefix), group=group,
                              stop_at_end=True)  # fmt: skip
    finally:
        c.close()
    return stats, r


def test_ensure_topics_is_idempotent(prefix):
    assert set(kafka.ensure_topics(BOOTSTRAP, prefix).values()) == {"exists"}


def test_replay_rebuilds_the_lake_exactly(prefix, tmp_path):
    original, replayed = LakeWriter(tmp_path / "orig"), tmp_path / "replay"
    pub = kafka.PagePublisher(BOOTSTRAP, prefix)
    pages = _pages(12)
    for p in pages:
        original.write(p, "run-1", NOW)
        pub.publish(p, "run-1", NOW)
    pages[0].records = [{"value": 999}]  # a re-fetch of the same request: same key, new data
    original.write(pages[0], "run-2", NOW)
    pub.publish(pages[0], "run-2", NOW)
    assert pub.close() == {"sent": 13, "delivered": 13, "failed": 0}

    stats, r = _replay(prefix, replayed)
    assert stats.dead_lettered == 0 and r.pages == 13  # compaction may drop the old one later

    files = sorted(p.relative_to(tmp_path / "orig") for p in (tmp_path / "orig").rglob("*.parquet"))
    assert files == sorted(p.relative_to(replayed) for p in replayed.rglob("*.parquet"))
    for f in files:  # latest version wins, byte-for-byte the same rows
        assert pq.read_table(tmp_path / "orig" / f).equals(pq.read_table(replayed / f))


def test_poison_message_lands_in_dlq_with_its_origin(prefix, tmp_path):
    from confluent_kafka import Consumer, Producer

    p = Producer({"bootstrap.servers": BOOTSTRAP})
    p.produce(kafka.pages_topic(prefix), key=b"bad", value=b"{not json")
    p.flush(10)
    stats, r = _replay(prefix, tmp_path)
    assert (stats.dead_lettered, r.pages) == (1, 0)

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"dlq-{prefix}",
                  "auto.offset.reset": "earliest"})  # fmt: skip
    c.subscribe([kafka.dlq_topic(prefix)])
    msg = None
    for _ in range(30):
        msg = c.poll(1.0)
        if msg is not None and msg.error() is None:
            break
    c.close()
    assert msg is not None and msg.value() == b"{not json"
    headers = dict(msg.headers())
    assert headers["dlq.origin"].startswith(kafka.pages_topic(prefix).encode())
    assert b"undecodable" in headers["dlq.error"]
