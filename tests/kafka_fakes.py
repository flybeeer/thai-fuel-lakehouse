"""Fake Kafka clients and recorded events for the streaming and orchestration tests."""

import copy
import json
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka.schema_registry.avro import AvroDeserializer

from ingestion import bangchak
from streaming import consume, events, produce
from streaming.config import MARKET_TICKS, PUMP_PRICE_CHANGED

FIXTURE = Path(__file__).parent / "fixtures" / "bangchak_redacted.json"
FETCHED_AT = datetime(2026, 12, 11, 14, 0, tzinfo=UTC)
BAR_TIME = datetime(2026, 12, 11, 13, 59, tzinfo=UTC)


def bangchak_payload(tomorrow_first_product: float | None = None):
    payload = json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]
    if tomorrow_first_product is not None:
        payload = copy.deepcopy(payload)
        items = json.loads(payload[0]["OilList"])
        items[0]["PriceTomorrow"] = tomorrow_first_product
        payload[0]["OilList"] = json.dumps(items)
    return payload


class FakeMessage:
    def __init__(self, topic, value, key=None, partition=0, offset=0, error=None):
        self._topic, self._value, self._key = topic, value, key
        self._partition, self._offset, self._error = partition, offset, error

    def topic(self):
        return self._topic

    def value(self):
        return self._value

    def key(self):
        return self._key

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def error(self):
        return self._error


class FakeProducer:
    """Records what would be sent; delivery always succeeds."""

    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers or []})
        if on_delivery:
            on_delivery(None, None)

    def flush(self, timeout=None):
        return 0


class FakeConsumer:
    def __init__(self, messages):
        self.queue = list(messages)
        self.commits = 0

    def poll(self, timeout=None):
        return self.queue.pop(0) if self.queue else None

    def commit(self, asynchronous=True):
        self.commits += 1


def deserializers(registry):
    return {
        topic: AvroDeserializer(registry, events.schema_text(produce.SCHEMAS[topic]))
        for topic in consume.TABLES
    }


def as_messages(sent, start_offset=0):
    return [
        FakeMessage(item["topic"], item["value"], key=item["key"], offset=start_offset + index)
        for index, item in enumerate(sent)
    ]


def bangchak_payload_row(payload):
    return bangchak.to_bronze(payload, FETCHED_AT)[0]


def produced(registry):
    """Serialize one tick and one price change the way the producers do."""
    producer = FakeProducer()
    ticks = produce.tick_events(
        [{"symbol": "BZ=F", "observed_at": BAR_TIME, "close": 84.12}], FETCHED_AT
    )
    produce.publish(producer, MARKET_TICKS, ticks, produce.serializer_for(MARKET_TICKS, registry))
    changes = produce.pump_events(bangchak_payload(tomorrow_first_product=33.0), FETCHED_AT)
    produce.publish(
        producer, PUMP_PRICE_CHANGED, changes, produce.serializer_for(PUMP_PRICE_CHANGED, registry)
    )
    return producer.sent
