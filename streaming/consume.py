"""Micro-batch consumer: Kafka topics into bronze Iceberg tables, bad messages to the DLQ.

    uv run python -m streaming.consume
    uv run python -m streaming.consume --create-ais-table   # once, before the first AIS message

Order per batch (ADR-007): poll until idle or full, write good records to bronze, send bad ones
to lakehouse.dlq, and only then commit offsets. A crash before the commit replays the batch;
the upsert on event_id absorbs the replay, so bronze sees each event once.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dlt
from confluent_kafka import KafkaException
from confluent_kafka.serialization import MessageField, SerializationContext

from ingestion.lake import bronze_pipeline
from streaming.config import AIS_MESSAGES, DEAD_LETTERS, MARKET_TICKS, PUMP_PRICE_CHANGED

TABLES = {
    MARKET_TICKS.name: "market_ticks",
    PUMP_PRICE_CHANGED.name: "pump_price_changed",
    AIS_MESSAGES.name: "ais_tanker_position",
}
LINEAGE_COLUMNS: dict[str, dict[str, Any]] = {
    "kafka_partition": {"data_type": "bigint", "nullable": False},
    "kafka_offset": {"data_type": "bigint", "nullable": False},
    "consumed_at_utc": {"data_type": "timestamp", "nullable": False},
}
# Nullable fields need a type up front: a batch where every value is null cannot imply one.
# AIS lists every column, so its table can also be created before the first message.
TYPED_COLUMNS: dict[str, dict[str, dict[str, Any]]] = {
    PUMP_PRICE_CHANGED.name: {"announced_at": {"data_type": "timestamp"}},
    AIS_MESSAGES.name: {
        "event_id": {"data_type": "text", "nullable": False},
        "mmsi": {"data_type": "bigint", "nullable": False},
        "received_at": {"data_type": "timestamp", "nullable": False},
        "latitude": {"data_type": "double", "nullable": False},
        "longitude": {"data_type": "double", "nullable": False},
        "speed_knots": {"data_type": "double"},
        "course_degrees": {"data_type": "double"},
        "nav_status": {"data_type": "bigint"},
        "imo": {"data_type": "bigint"},
        "ship_name": {"data_type": "text"},
        "call_sign": {"data_type": "text"},
        "ship_type": {"data_type": "bigint", "nullable": False},
        "length_m": {"data_type": "bigint"},
        "beam_m": {"data_type": "bigint"},
        "draught_m": {"data_type": "double"},
        "destination": {"data_type": "text"},
    },
}
MAX_MESSAGES = 5000
IDLE_SECONDS = 10.0

Deserializer = Callable[[bytes | None, SerializationContext], Any]


@dataclass(frozen=True)
class DeadLetter:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    error: str


@dataclass
class Batch:
    rows: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    dead: list[DeadLetter] = field(default_factory=list)
    size: int = 0


def check_business_rules(topic: str, record: Mapping[str, Any]) -> None:
    """Rules Avro cannot express. A failure sends the message to the DLQ, not the run down."""
    if topic == MARKET_TICKS.name and not record["price"] > 0:
        raise ValueError(f"price must be positive, got {record['price']}")
    if topic == PUMP_PRICE_CHANGED.name:
        for name in ("previous_price_thb", "new_price_thb"):
            if not record[name] > 0:
                raise ValueError(f"{name} must be positive, got {record[name]}")
    if topic == AIS_MESSAGES.name:
        if abs(record["latitude"]) > 90 or abs(record["longitude"]) > 180:
            raise ValueError(f"no such place: {record['latitude']}, {record['longitude']}")


def split(
    messages: Iterable[Any],
    deserializers: Mapping[str, Deserializer],
    consumed_at: datetime,
) -> Batch:
    """Deserialize and check each message; a bad one becomes a dead letter, not an exception."""
    batch = Batch()
    for message in messages:
        if message.error() is not None:
            # Broker or network trouble is not bad data: stop before committing anything.
            raise KafkaException(message.error())
        batch.size += 1
        topic = message.topic()
        try:
            record = deserializers[topic](
                message.value(), SerializationContext(topic, MessageField.VALUE)
            )
            if record is None:
                raise ValueError("empty message")
            check_business_rules(topic, record)
        except Exception as error:  # noqa: BLE001 - any decode or rule failure goes to the DLQ
            batch.dead.append(
                DeadLetter(
                    topic=topic,
                    partition=message.partition(),
                    offset=message.offset(),
                    key=message.key(),
                    value=message.value(),
                    error=f"{type(error).__name__}: {error}",
                )
            )
            continue
        row = {
            **record,
            "kafka_partition": message.partition(),
            "kafka_offset": message.offset(),
            "consumed_at_utc": consumed_at,
        }
        batch.rows.setdefault(topic, []).append(row)
    return batch


def bronze_resource(topic: str, rows: list[dict[str, Any]]):
    @dlt.resource(
        name=TABLES[topic],
        primary_key="event_id",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns={**LINEAGE_COLUMNS, **TYPED_COLUMNS.get(topic, {})},
    )
    def resource():
        yield rows

    return resource


def latest_per_event(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One row per event_id, the last one read.

    The Iceberg upsert refuses a batch that repeats a key. Producers re-send events, so after a
    missed run one batch can hold both copies, and failing on it would block the topic for good.
    """
    return list({row["event_id"]: row for row in rows}.values())


def create_ais_table(warehouse: str, pipelines_dir: Path | None = None) -> None:
    """Create bronze/ais_tanker_position without rows; leaves an existing table's rows alone.

    The dbt models read this table, and would fail until the bridge has sent its first message.
    """

    import pyarrow as pa

    arrow_types = {
        "text": pa.string(),
        "bigint": pa.int64(),
        "double": pa.float64(),
        "timestamp": pa.timestamp("us", tz="UTC"),
    }
    # dlt adds its own two columns to rows but not to Arrow tables, and Iceberg cannot add a
    # required column later.
    dlt_columns = {
        name: {"data_type": "text", "nullable": False} for name in ("_dlt_load_id", "_dlt_id")
    }
    columns = {**TYPED_COLUMNS[AIS_MESSAGES.name], **LINEAGE_COLUMNS, **dlt_columns}
    schema = pa.schema(
        [
            pa.field(name, arrow_types[column["data_type"]], nullable=column.get("nullable", True))
            for name, column in columns.items()
        ]
    )
    empty = dlt.resource(
        schema.empty_table(),
        name=TABLES[AIS_MESSAGES.name],
        primary_key="event_id",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=columns,
    )
    bronze_pipeline("kafka", warehouse, pipelines_dir).run(empty)


def load(batch: Batch, warehouse: str, pipelines_dir: Path | None = None) -> Any:
    resources = [
        bronze_resource(topic, latest_per_event(rows)) for topic, rows in batch.rows.items() if rows
    ]
    if not resources:
        return None
    return bronze_pipeline("kafka", warehouse, pipelines_dir).run(resources)


def send_dead_letters(producer: Any, dead: list[DeadLetter]) -> None:
    failures: list[str] = []

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            failures.append(str(error))

    for letter in dead:
        producer.produce(
            DEAD_LETTERS.name,
            key=letter.key,
            value=letter.value,
            headers=[
                ("error", letter.error.encode("utf-8")),
                ("source_topic", letter.topic.encode("utf-8")),
                ("source_partition", str(letter.partition).encode("utf-8")),
                ("source_offset", str(letter.offset).encode("utf-8")),
            ],
            on_delivery=on_delivery,
        )
    remaining = producer.flush(30)
    if remaining or failures:
        raise KafkaException(f"DLQ: {remaining} unsent, failures: {failures[:3]}")


def poll_batch(consumer: Any, max_messages: int, idle_seconds: float) -> list[Any]:
    """Messages until the topics have been quiet for idle_seconds, or max_messages arrive."""
    messages: list[Any] = []
    quiet_since = time.monotonic()
    while len(messages) < max_messages:
        message = consumer.poll(1.0)
        if message is None:
            if time.monotonic() - quiet_since >= idle_seconds:
                break
            continue
        quiet_since = time.monotonic()
        messages.append(message)
    return messages


def run_micro_batch(
    consumer: Any,
    dlq_producer: Any,
    deserializers: Mapping[str, Deserializer],
    warehouse: str,
    pipelines_dir: Path | None = None,
    max_messages: int = MAX_MESSAGES,
    idle_seconds: float = IDLE_SECONDS,
) -> Batch:
    messages = poll_batch(consumer, max_messages, idle_seconds)
    batch = split(messages, deserializers, datetime.now(UTC))
    load(batch, warehouse, pipelines_dir)
    if batch.dead:
        send_dead_letters(dlq_producer, batch.dead)
    if messages:
        consumer.commit(asynchronous=False)
    return batch


def run_until_idle(consumer: Any, dlq_producer: Any, deserializers, warehouse: str) -> list[Batch]:
    """Micro-batches until a poll comes back empty, i.e. the consumer has caught up."""
    batches = []
    while True:
        batch = run_micro_batch(consumer, dlq_producer, deserializers, warehouse)
        if batch.size == 0:
            return batches
        batches.append(batch)


def connect() -> tuple[Any, Any, dict[str, Deserializer]]:
    """Consumer subscribed to the event topics, DLQ producer, and Avro deserializers."""
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.schema_registry.avro import AvroDeserializer

    from streaming import events
    from streaming.config import CONSUMER_GROUP, SCHEMAS, kafka_config, schema_registry

    registry = schema_registry()
    consumer = Consumer(
        {
            **kafka_config(),
            "group.id": CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            # Offsets are committed by hand, after bronze has the batch.
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(list(TABLES))
    producer = Producer({**kafka_config(), "enable.idempotence": True, "acks": "all"})
    # The reader schema lets Avro resolve older writer schemas to the current fields.
    deserializers = {
        topic: AvroDeserializer(registry, events.schema_text(SCHEMAS[topic])) for topic in TABLES
    }
    return consumer, producer, deserializers


def main() -> None:
    from dotenv import load_dotenv

    from ingestion.lake import warehouse_url

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--create-ais-table", action="store_true", help="create the empty AIS table and stop"
    )
    args = parser.parse_args()
    load_dotenv()
    if args.create_ais_table:
        create_ais_table(warehouse_url())
        return
    consumer, producer, deserializers = connect()
    try:
        for batch in run_until_idle(consumer, producer, deserializers, warehouse_url()):
            loaded = {TABLES[topic]: len(rows) for topic, rows in batch.rows.items()}
            print(f"{batch.size} message(s): {loaded}, {len(batch.dead)} to DLQ", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
