import json
import random
import time

import pytest

import main
from src.ingestion.event_producer import EventProducer, make_event
from src.processing.stream_processor import StreamProcessor, _deserialize
from src.storage.clickhouse_manager import ClickHouseManager


class FakeConsumer:
    def __init__(self):
        self.commits = 0

    def commit(self):
        self.commits += 1


class FakeSink:
    def __init__(self, fail=False):
        self.fail = fail
        self.batches = []

    def bulk_insert(self, events):
        if self.fail:
            raise RuntimeError("clickhouse down")
        self.batches.append(list(events))
        return len(events)


class FakeClient:
    def __init__(self, result=None):
        self.calls = []
        self.result = result or []

    def execute(self, query, params=None):
        self.calls.append((query, params))
        return self.result


def event(i=1):
    e = make_event(random.Random(i))
    e["event_id"] = f"id-{i}"
    return e


def test_make_event_shape_and_unique_ids():
    rng = random.Random(1)
    events = [make_event(rng) for _ in range(100)]
    assert len({e["event_id"] for e in events}) == 100
    assert all(e["timestamp"].endswith("+00:00") for e in events)
    assert set(events[0]) == {"event_id", "user_id", "event_type", "session_id",
                               "properties", "timestamp", "country", "platform"}


def test_offset_committed_only_after_insert():
    consumer, sink = FakeConsumer(), FakeSink()
    p = StreamProcessor(consumer=consumer, clickhouse=sink, flush_size=3)
    for i in range(2):
        p.handle(event(i))
    assert consumer.commits == 0
    p.handle(event(2))
    assert consumer.commits == 1
    assert len(sink.batches[0]) == 3
    assert p.buffer == []


def test_insert_failure_keeps_buffer_and_never_commits():
    consumer, sink = FakeConsumer(), FakeSink(fail=True)
    p = StreamProcessor(consumer=consumer, clickhouse=sink, flush_size=2)
    p.handle(event(1))
    with pytest.raises(RuntimeError):
        p.handle(event(2))
    assert len(p.buffer) == 2
    assert consumer.commits == 0


def test_quiet_topic_interval_flush():
    consumer, sink = FakeConsumer(), FakeSink()
    p = StreamProcessor(consumer=consumer, clickhouse=sink, flush_size=100, flush_interval=5)
    p.handle(event(1))
    p.maybe_flush()
    assert sink.batches == []
    p._last_flush = time.time() - 10
    p.maybe_flush()
    assert len(sink.batches) == 1
    assert consumer.commits == 1


def test_malformed_messages_skipped_not_crashing():
    p = StreamProcessor(consumer=FakeConsumer(), clickhouse=FakeSink(), flush_size=10)
    assert p.handle(None) is False
    assert p.handle({"no_id": 1}) is False
    assert p.handle("junk") is False
    assert p.bad_messages == 3
    assert _deserialize(b"not json") is None
    assert _deserialize(b"[1,2]") is None
    assert _deserialize(json.dumps({"a": 1}).encode()) == {"a": 1}


def test_create_database_before_table():
    client = FakeClient()
    ClickHouseManager(client=client).create_tables()
    assert "CREATE DATABASE" in client.calls[0][0]
    assert "CREATE TABLE" in client.calls[1][0]
    assert "MergeTree" in client.calls[1][0]


def test_bulk_insert_names_columns_and_json_properties():
    client = FakeClient()
    ch = ClickHouseManager(client=client)
    assert ch.bulk_insert([event(1)]) == 1
    query, rows = client.calls[0]
    assert "(event_id, user_id, event_type, session_id, properties, timestamp, country, platform)" in query
    assert json.loads(rows[0][4])["page"].startswith("/p/")
    assert ch.bulk_insert([]) == 0
    assert len(client.calls) == 1


def test_query_top_events_validates_and_parameterizes_hours():
    client = FakeClient(result=[("click", 10, 8)])
    ch = ClickHouseManager(client=client)
    assert ch.query_top_events(hours=24) == [{"event_type": "click", "count": 10, "unique_users": 8}]
    assert client.calls[0][1] == {"hours": 24}
    for bad in (0, -1, "1; DROP TABLE", 1.5, True):
        with pytest.raises(ValueError):
            ch.query_top_events(hours=bad)


class FakeFuture:
    def get(self, timeout=None):
        return True


class FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushes = 0
        self.closed = False

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        return FakeFuture()

    def flush(self):
        self.flushes += 1

    def close(self):
        self.closed = True


def test_producer_bounded_run_flushes():
    fake = FakeProducer()
    producer = EventProducer(producer=fake, topic="t")
    assert producer.produce(count=25, rate_per_second=0, rng=random.Random(3)) == 25
    assert len(fake.sent) == 25
    assert fake.flushes >= 1
    producer.close()
    assert fake.closed


def test_demo_seeded_counts():
    sink = main.run_demo(total=5000, batch_size=1000, seed=42)
    assert sink.events == 5000
    assert sink.batches == 5
    assert sum(sink.by_type.values()) == 5000


def test_unknown_mode_exits_with_usage():
    assert main.main(["bogus"]) == 2
    assert main.main(["demo", "extra"]) == 2
    assert "processor" in main.MODES
