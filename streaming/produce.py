"""Producers: Bangchak price announcements and market ticks into Kafka.

    uv run python -m streaming.produce            # both
    uv run python -m streaming.produce pump       # pump.price_changed only
    uv run python -m streaming.produce ticks      # market.ticks only

Events carry deterministic ids, so running a producer twice sends duplicates that the consumer
collapses on event_id. That keeps the producers stateless (ADR-007).
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from ingestion import bangchak
from streaming import events
from streaming.config import MARKET_TICKS, PUMP_PRICE_CHANGED, Topic, kafka_config, schema_registry

# Symbol -> currency of its price.
MARKET_SYMBOLS = {"BZ=F": "USD", "THB=X": "THB"}
SCHEMAS = {MARKET_TICKS.name: "market_tick", PUMP_PRICE_CHANGED.name: "pump_price_changed"}


class DeliveryError(RuntimeError):
    pass


def pump_events(payload: Any, fetched_at_utc: datetime) -> list[dict[str, Any]]:
    """Announced price changes in one Bangchak payload (validated like the bronze load)."""
    bangchak.validate(payload)
    changes = (
        events.pump_price_changed(row) for row in bangchak.to_bronze(payload, fetched_at_utc)
    )
    return [change for change in changes if change is not None]


def latest_bars(symbols: Iterable[str]) -> list[dict[str, Any]]:
    """The newest one-minute bar per symbol from Yahoo; outside trading hours, the last one."""
    import yfinance as yf

    bars = []
    for symbol in symbols:
        frame = yf.Ticker(symbol).history(period="1d", interval="1m")
        if frame.empty:
            continue
        observed_at = frame.index[-1].to_pydatetime().astimezone(UTC)
        bars.append(
            {"symbol": symbol, "observed_at": observed_at, "close": frame["Close"].iloc[-1]}
        )
    return bars


def tick_events(bars: Iterable[Mapping[str, Any]], produced_at: datetime) -> list[dict[str, Any]]:
    return [
        events.market_tick(
            symbol=bar["symbol"],
            price=round(float(bar["close"]), 4),
            currency=MARKET_SYMBOLS[bar["symbol"]],
            observed_at=bar["observed_at"],
            produced_at=produced_at,
        )
        for bar in bars
    ]


def serializer_for(topic: Topic, registry: SchemaRegistryClient) -> AvroSerializer:
    return AvroSerializer(registry, events.schema_text(SCHEMAS[topic.name]))


def publish(
    producer: Any,
    topic: Topic,
    records: list[dict[str, Any]],
    value_serializer: Any,
) -> int:
    """Send records keyed by event_id and wait for every acknowledgement."""
    key_serializer = StringSerializer("utf_8")
    failures: list[str] = []

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            failures.append(str(error))

    for record in records:
        producer.produce(
            topic.name,
            key=key_serializer(record["event_id"]),
            value=value_serializer(record, SerializationContext(topic.name, MessageField.VALUE)),
            on_delivery=on_delivery,
        )
    remaining = producer.flush(30)
    if remaining or failures:
        raise DeliveryError(f"{topic.name}: {remaining} unsent, failures: {failures[:3]}")
    return len(records)


def main() -> None:
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("what", nargs="?", choices=["pump", "ticks", "all"], default="all")
    args = parser.parse_args()
    load_dotenv()

    now = datetime.now(UTC)
    registry = schema_registry()
    # Idempotent produce: a retried send cannot duplicate a message within a partition.
    producer = Producer({**kafka_config(), "enable.idempotence": True, "acks": "all"})
    if args.what in ("pump", "all"):
        changes = pump_events(bangchak.fetch_raw(), now)
        sent = publish(
            producer, PUMP_PRICE_CHANGED, changes, serializer_for(PUMP_PRICE_CHANGED, registry)
        )
        print(f"{PUMP_PRICE_CHANGED.name}: {sent} announced change(s)", flush=True)
    if args.what in ("ticks", "all"):
        ticks = tick_events(latest_bars(MARKET_SYMBOLS), now)
        sent = publish(producer, MARKET_TICKS, ticks, serializer_for(MARKET_TICKS, registry))
        print(f"{MARKET_TICKS.name}: {sent} tick(s)", flush=True)


if __name__ == "__main__":
    main()
