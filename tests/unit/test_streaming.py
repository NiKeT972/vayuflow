"""Streaming path without a broker: message format, the consume loop, spike alerts."""

from datetime import UTC, datetime, timedelta

import pytest
from confluent_kafka import KafkaError

from vayuflow.ingest.base import RawPage
from vayuflow.streaming import kafka
from vayuflow.streaming.handlers import Replayer, SpikeAlerts

NOW = datetime(2026, 12, 18, 6, 30, tzinfo=UTC)


def _page(records, *, entity="hour", source="openaq", loc=4321):
    return RawPage(source=source, entity=entity, endpoint="https://api.openaq.org/v3/x",
                   params={"location_id": loc, "datetime_from": "2026-12-18T03:00:00Z"},
                   target_hour=datetime(2026, 12, 18, 6, tzinfo=UTC), http_status=200,
                   latency_ms=120, payload={"results": records}, records=records)  # fmt: skip


def _hour(pol, value, start):
    return {"parameter": {"name": pol, "units": "µg/m³"}, "value": value,
            "period": {"datetimeFrom": {"utc": start.strftime("%Y-%m-%dT%H:%M:%SZ")}},
            "coverage": {"percentComplete": 100}}  # fmt: skip


def test_message_round_trip_keeps_identity():
    page = _page([_hour("pm25", 40, NOW)])
    msg = kafka.decode(kafka.encode(page, "run-1", NOW))
    assert msg.page.request_key == page.request_key
    assert msg.page.content_hash == page.content_hash
    assert (msg.run_id, msg.ingested_at) == ("run-1", NOW)


@pytest.mark.parametrize("raw", [b"not json", b'{"v": 99}', b'{"v": 1}', None])
def test_undecodable_messages_are_poison(raw):
    with pytest.raises(kafka.PoisonMessageError):
        kafka.decode(raw)


# --- consume loop -------------------------------------------------------------------


class _Err:
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code

    def fatal(self):
        return False


class _Msg:
    def __init__(self, value, offset, *, err=None, partition=0):
        self._v, self._o, self._e, self._p = value, offset, err, partition

    def value(self):
        return self._v

    def key(self):
        return b"k"

    def error(self):
        return self._e

    def topic(self):
        return "vf.bronze.pages"

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def headers(self):
        return [("source", b"openaq")]


class _Consumer:
    def __init__(self, msgs):
        self.msgs = list(msgs)
        self.committed: list[int] = []

    def poll(self, _t):
        return (
            self.msgs.pop(0) if self.msgs else _Msg(None, -1, err=_Err(KafkaError._PARTITION_EOF))
        )

    def assignment(self):
        return [0]

    def commit(self, message, asynchronous):
        self.committed.append(message.offset())


class _Dlq:
    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def produce(self, topic, key, value, headers, on_delivery):
        self.sent.append(dict(headers))
        on_delivery("broker down" if self.fail else None, None)

    def flush(self, _t):
        return 0


def _run(msgs, handler, dlq=None):
    c, d = _Consumer(msgs), dlq or _Dlq()
    stats = kafka.consume(c, handler, dlq=d, dlq_topic_name="vf.dlq", group="g",
                          stop_at_end=True, sleep=lambda s: None)  # fmt: skip
    return stats, c, d


GOOD = kafka.encode(_page([_hour("pm25", 40, NOW)]), "r", NOW)


def test_commits_each_offset_after_handling():
    seen = []
    stats, c, d = _run([_Msg(GOOD, 0), _Msg(GOOD, 1)], seen.append)
    assert stats.processed == 2 and c.committed == [0, 1] and not d.sent and len(seen) == 2


def test_transient_failure_is_retried_then_succeeds():
    calls = []

    def flaky(m):
        calls.append(m)
        if len(calls) < 3:
            raise ConnectionError("postgres blip")

    stats, c, _ = _run([_Msg(GOOD, 0)], flaky)
    assert (stats.processed, stats.retried, stats.dead_lettered) == (1, 2, 0)
    assert c.committed == [0]


def test_persistent_failure_and_poison_go_to_dlq_and_the_loop_moves_on():
    def boom(m):
        raise ValueError("bad page")

    stats, c, d = _run([_Msg(b"garbage", 0), _Msg(GOOD, 1)], boom)
    assert stats.dead_lettered == 2 and c.committed == [0, 1]
    assert stats.retried == 2  # the poison message is not retried; the bad page is, twice
    assert d.sent[0]["dlq.origin"] == b"vf.bronze.pages/0/0"
    assert b"undecodable" in d.sent[0]["dlq.error"] and d.sent[0]["source"] == b"openaq"


def test_dlq_write_failure_does_not_commit():
    with pytest.raises(RuntimeError):
        _run([_Msg(b"garbage", 0)], lambda m: None, dlq=_Dlq(fail=True))


# --- handlers -----------------------------------------------------------------------


class _Alerter:
    def __init__(self):
        self.sent = []

    def send(self, key, severity, text, *, run_id=None, cooldown=None):
        self.sent.append((key, text))
        return False


def _alerts(page):
    a = _Alerter()
    SpikeAlerts(a, station_names={("openaq", "4321"): "Colaba"}, now=lambda: NOW)(
        kafka.PageMessage(page, "r", NOW)
    )
    return a.sent


def test_recent_poor_hour_alerts_once_per_station_and_pollutant_with_the_worst_value():
    h = NOW.replace(minute=0) - timedelta(hours=1)
    sent = _alerts(_page([_hour("pm25", 120, h), _hour("pm25", 150, h - timedelta(hours=1)),
                          _hour("pm10", 100, h), _hour("no2", 900, h)]))  # fmt: skip
    assert len(sent) == 1
    key, text = sent[0]
    assert key == "spike:openaq:4321:pm25"
    assert "150 ug/m3 at Colaba" in text and "IST" in text


def test_old_readings_and_non_concentration_pages_never_alert():
    old = NOW - timedelta(days=30)
    assert _alerts(_page([_hour("pm25", 400, old)])) == []  # a replay or backfill
    assert _alerts(_page([{"pollutant_id": "PM2.5", "avg_value": "400"}], entity="record",
                         source="cpcb")) == []  # fmt: skip


def test_replay_writes_the_same_file_twice_idempotently(tmp_path):
    r = Replayer(tmp_path)
    page = _page([_hour("pm25", 40, NOW)])
    for _ in range(2):
        r(kafka.PageMessage(page, "r", NOW))
    files = list(tmp_path.rglob("*.parquet"))
    assert len(files) == 1 and files[0].name == f"{page.request_key}.parquet"
