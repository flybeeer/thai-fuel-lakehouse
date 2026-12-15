"""Streaming: event building, Avro wire format, and the micro-batch consumer, all offline.

A mock schema registry and fake Kafka clients stand in for Aiven; the bronze writes are real
Iceberg tables in a temporary warehouse.
"""

from datetime import UTC, date, datetime

import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from kafka_fakes import (
    BAR_TIME,
    FETCHED_AT,
    FakeConsumer,
    FakeMessage,
    FakeProducer,
    as_messages,
    bangchak_payload,
    bangchak_payload_row,
    deserializers,
    produced,
)

from ingestion.lake import read_table_dir, table_dir
from streaming import consume, events, produce
from streaming.admin import ensure_topics, missing_topics
from streaming.config import DEAD_LETTERS, MARKET_TICKS, PUMP_PRICE_CHANGED, TOPICS


@pytest.fixture
def registry():
    return SchemaRegistryClient.new_client({"url": "mock://streaming-tests"})


def test_project_stays_within_free_tier_topic_limits():
    assert len(TOPICS) <= 5
    assert all(topic.partitions <= 2 for topic in TOPICS)


def test_unchanged_prices_announce_nothing():
    # In the recorded sample, tomorrow equals today for every product.
    assert produce.pump_events(bangchak_payload(), FETCHED_AT) == []


def test_announced_change_becomes_one_event():
    [event] = produce.pump_events(bangchak_payload(tomorrow_first_product=33.0), FETCHED_AT)
    snapshot = bangchak_payload()
    first = bangchak_payload_row(snapshot)
    assert event["product_name"] == first["product_name"]
    assert event["new_price_thb"] == 33.0
    assert event["change_thb"] == round(33.0 - first["price_today_thb"], 2)
    assert event["effective_date"] == date.fromordinal(first["snapshot_date"].toordinal() + 1)
    assert events.is_valid("pump_price_changed", event)
    # Same announcement fetched twice: same id, so bronze keeps one row.
    [again] = produce.pump_events(bangchak_payload(tomorrow_first_product=33.0), FETCHED_AT)
    assert again["event_id"] == event["event_id"]


def test_ticks_match_schema_and_dedupe_by_bar():
    bars = [
        {"symbol": "BZ=F", "observed_at": BAR_TIME, "close": 84.123456},
        {"symbol": "THB=X", "observed_at": BAR_TIME, "close": 34.01},
    ]
    ticks = produce.tick_events(bars, FETCHED_AT)
    assert [tick["currency"] for tick in ticks] == ["USD", "THB"]
    assert ticks[0]["price"] == 84.1235
    assert all(events.is_valid("market_tick", tick) for tick in ticks)
    assert produce.tick_events(bars, datetime.now(UTC))[0]["event_id"] == ticks[0]["event_id"]


def test_messages_use_confluent_wire_format(registry):
    sent = produced(registry)
    assert [item["topic"] for item in sent] == [MARKET_TICKS.name, PUMP_PRICE_CHANGED.name]
    for item in sent:
        assert item["value"][0] == 0  # magic byte, then a 4-byte schema id
        assert len(item["key"]) == 64  # sha256 event_id


def test_micro_batch_loads_bronze_routes_bad_messages_and_commits(registry, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    good = as_messages(produced(registry))
    garbage = FakeMessage(MARKET_TICKS.name, b"not avro", key=b"k", partition=1, offset=7)
    negative = produce.tick_events(
        [{"symbol": "BZ=F", "observed_at": BAR_TIME, "close": -1.0}], FETCHED_AT
    )
    sink = FakeProducer()
    produce.publish(sink, MARKET_TICKS, negative, produce.serializer_for(MARKET_TICKS, registry))
    bad_price = as_messages(sink.sent, start_offset=8)

    consumer = FakeConsumer([*good, garbage, *bad_price])
    dlq = FakeProducer()
    batch = consume.run_micro_batch(
        consumer, dlq, deserializers(registry), warehouse, tmp_path / "dlt", idle_seconds=0
    )

    assert batch.size == 4
    assert consumer.commits == 1
    ticks = read_table_dir(table_dir(warehouse, "market_ticks"))
    changes = read_table_dir(table_dir(warehouse, "pump_price_changed"))
    assert [row["price"] for row in ticks] == [84.12]
    assert changes[0]["new_price_thb"] == 33.0
    snapshot_date = bangchak_payload_row(bangchak_payload())["snapshot_date"]
    assert changes[0]["effective_date"] == date.fromordinal(snapshot_date.toordinal() + 1)

    assert [item["topic"] for item in dlq.sent] == [DEAD_LETTERS.name, DEAD_LETTERS.name]
    headers = [dict(item["headers"]) for item in dlq.sent]
    assert headers[0]["source_offset"] == b"7"
    assert headers[0]["source_topic"] == MARKET_TICKS.name.encode()
    assert b"price must be positive" in headers[1]["error"]
    assert dlq.sent[0]["value"] == b"not avro"  # the original bytes, for replay


def test_replayed_batch_does_not_duplicate_bronze(registry, tmp_path):
    # A crash after the load but before the commit replays the same messages.
    warehouse = (tmp_path / "warehouse").as_uri()
    messages = as_messages(produced(registry))
    for _ in range(2):
        consume.run_micro_batch(
            FakeConsumer(messages),
            FakeProducer(),
            deserializers(registry),
            warehouse,
            tmp_path / "dlt",
            idle_seconds=0,
        )
    assert len(read_table_dir(table_dir(warehouse, "market_ticks"))) == 1
    assert len(read_table_dir(table_dir(warehouse, "pump_price_changed"))) == 1


def test_event_repeated_in_one_batch_loads_once(registry, tmp_path):
    # A run that failed after producing leaves both its events and the next run's copies unread.
    warehouse = (tmp_path / "warehouse").as_uri()
    messages = as_messages(produced(registry))
    consumer = FakeConsumer([*messages, *messages])
    consume.run_micro_batch(
        consumer,
        FakeProducer(),
        deserializers(registry),
        warehouse,
        tmp_path / "dlt",
        idle_seconds=0,
    )
    assert consumer.commits == 1
    assert len(read_table_dir(table_dir(warehouse, "market_ticks"))) == 1


def test_failed_load_commits_nothing(registry, tmp_path, monkeypatch):
    def broken_load(*args, **kwargs):
        raise OSError("bucket unreachable")

    monkeypatch.setattr(consume, "load", broken_load)
    consumer = FakeConsumer(as_messages(produced(registry)))
    with pytest.raises(OSError):
        consume.run_micro_batch(
            consumer, FakeProducer(), deserializers(registry), "unused", idle_seconds=0
        )
    assert consumer.commits == 0


def test_broker_error_stops_the_batch(registry):
    broken = FakeMessage(MARKET_TICKS.name, None, error=KafkaError(KafkaError._TRANSPORT))
    consumer = FakeConsumer([broken])
    with pytest.raises(KafkaException):
        consume.run_micro_batch(
            consumer, FakeProducer(), deserializers(registry), "unused", idle_seconds=0
        )
    assert consumer.commits == 0


def test_empty_poll_loads_and_commits_nothing(registry, tmp_path):
    consumer = FakeConsumer([])
    batch = consume.run_micro_batch(
        consumer, FakeProducer(), deserializers(registry), "unused", idle_seconds=0
    )
    assert batch.size == 0
    assert consumer.commits == 0


class FakeFuture:
    def result(self):
        return None


class FakeAdmin:
    def __init__(self, existing):
        self.existing = set(existing)
        self.created = []

    def list_topics(self, timeout=None):
        return type("Metadata", (), {"topics": {name: None for name in self.existing}})()

    def create_topics(self, new_topics):
        self.created.extend(topic.topic for topic in new_topics)
        return {topic.topic: FakeFuture() for topic in new_topics}


def test_ensure_topics_creates_only_missing():
    admin = FakeAdmin({MARKET_TICKS.name, "someone.elses.topic"})
    created = ensure_topics(admin)
    assert MARKET_TICKS.name not in created
    assert set(created) == {topic.name for topic in TOPICS} - {MARKET_TICKS.name}
    assert ensure_topics(FakeAdmin({topic.name for topic in TOPICS})) == []
    assert missing_topics({topic.name for topic in TOPICS}) == []


def test_bootstrap_rejects_a_url_without_echoing_it(monkeypatch):
    from streaming.config import bootstrap_servers

    registry_uri = "https://user:s3cret@registry.example:1234"
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", registry_uri)
    with pytest.raises(RuntimeError) as error:
        bootstrap_servers()
    assert "s3cret" not in str(error.value)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.example:22859")
    assert bootstrap_servers() == "kafka.example:22859"
