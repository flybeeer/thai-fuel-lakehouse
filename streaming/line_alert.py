"""LINE alert: broadcast announced pump price changes from Kafka (ADR-008).

    uv run python -m streaming.line_alert            # send, then commit offsets
    uv run python -m streaming.line_alert --dry-run  # print the messages, send and commit nothing

A consumer group of its own, so an alert problem never holds back bronze and the other way
round. Offsets are committed only after LINE accepted the message. The retry key comes from the
event ids, so a replay, or the producer's second evening run, is not delivered twice.
"""

from __future__ import annotations

import argparse
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import httpx

from ingestion.bangchak import BANGKOK
from ingestion.lake import read_table_dir, table_dir
from streaming.config import PUMP_PRICE_CHANGED, required
from streaming.consume import IDLE_SECONDS, MAX_MESSAGES, Deserializer, poll_batch, split

ALERT_GROUP = "line-alert"
BROADCAST_URL = "https://api.line.me/v2/bot/message/broadcast"
RETRY_WAITS_SECONDS = (2.0, 8.0)
# Any fixed UUID works; changing it would make already sent alerts look new.
RETRY_KEY_NAMESPACE = uuid.UUID("6f0a3c52-5f0e-4f1b-9a55-3c1d1f7f2b60")
THAI_MONTHS = (
    "ม.ค.",
    "ก.พ.",
    "มี.ค.",
    "เม.ย.",
    "พ.ค.",
    "มิ.ย.",
    "ก.ค.",
    "ส.ค.",
    "ก.ย.",
    "ต.ค.",
    "พ.ย.",
    "ธ.ค.",
)


class LineError(RuntimeError):
    pass


@dataclass(frozen=True)
class MarketContext:
    """Brent and USD/THB as of the latest day in gold."""

    brent_usd_per_bbl: float
    brent_trade_date: date
    thb_per_usd: float


@dataclass(frozen=True)
class Alert:
    retry_key: str
    text: str


def announcements(
    events: Iterable[Mapping[str, Any]], today: date
) -> dict[date, list[Mapping[str, Any]]]:
    """Changes worth alerting on, by effective date, largest rise first.

    Events already in effect before today are old news (a first run or a long outage). If a
    price was revised, only the last announcement for that product and day counts.
    """
    latest: dict[tuple[date, str], Mapping[str, Any]] = {}
    for event in sorted(events, key=lambda event: event["observed_at"]):
        if event["effective_date"] >= today:
            latest[(event["effective_date"], event["product_name"])] = event
    grouped: dict[date, list[Mapping[str, Any]]] = {}
    for (effective, _), event in sorted(latest.items()):
        grouped.setdefault(effective, []).append(event)
    for changes in grouped.values():
        changes.sort(key=lambda event: -event["change_thb"])
    return grouped


def retry_key(changes: Iterable[Mapping[str, Any]]) -> str:
    """Same set of changes, same key: LINE answers 409 instead of delivering it again."""
    return str(uuid.uuid5(RETRY_KEY_NAMESPACE, "|".join(sorted(c["event_id"] for c in changes))))


def thai_date(day: date) -> str:
    return f"{day.day} {THAI_MONTHS[day.month - 1]} {day.year + 543}"


def message_text(
    effective: date, changes: Iterable[Mapping[str, Any]], context: MarketContext | None
) -> str:
    lines = [f"บางจากปรับราคาน้ำมัน มีผล {thai_date(effective)}", ""]
    for change in changes:
        arrow = "▲" if change["change_thb"] > 0 else "▼"
        lines.append(
            f"{arrow} {change['product_name']} {change['change_thb']:+.2f} "
            f"→ {change['new_price_thb']:.2f} บาท/ลิตร"
        )
    if context is not None:
        lines += [
            "",
            f"Brent {context.brent_usd_per_bbl:.2f} USD/bbl ({thai_date(context.brent_trade_date)})"
            f" | {context.thb_per_usd:.2f} บาท/USD",
        ]
    return "\n".join(lines)


def market_context(warehouse: str) -> MarketContext | None:
    """Latest Brent and USD/THB in gold.fct_pump_price_daily, or None if they are missing."""
    rows = read_table_dir(table_dir(warehouse, "fct_pump_price_daily", "gold"), "price_date")
    if not rows or rows[-1]["brent_usd_per_bbl"] is None or rows[-1]["thb_per_usd"] is None:
        return None
    return MarketContext(
        brent_usd_per_bbl=float(rows[-1]["brent_usd_per_bbl"]),
        brent_trade_date=rows[-1]["brent_trade_date"],
        thb_per_usd=float(rows[-1]["thb_per_usd"]),
    )


def context_or_none(load_context: Callable[[], MarketContext | None]) -> MarketContext | None:
    """The context line is a nice-to-have: without it the price alert still goes out."""
    try:
        return load_context()
    except Exception as error:  # noqa: BLE001 - any storage failure means "no context"
        print(f"no market context from gold: {type(error).__name__}", flush=True)
        return None


def broadcast(
    client: httpx.Client,
    token: str,
    alert: Alert,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Send to every friend of the LINE account; False if LINE had already accepted it.

    Timeouts and 5xx are retried with the same key, as LINE documents. Other errors (bad token,
    quota used up) cannot be fixed by retrying now, so they fail the run.
    """
    outcome = ""
    for wait in (*RETRY_WAITS_SECONDS, None):
        try:
            response = client.post(
                BROADCAST_URL,
                headers={"Authorization": f"Bearer {token}", "X-Line-Retry-Key": alert.retry_key},
                json={"messages": [{"type": "text", "text": alert.text}]},
            )
        except httpx.TransportError as error:
            outcome = type(error).__name__
        else:
            if response.is_success:
                return True
            if response.status_code == 409:
                return False
            outcome = f"HTTP {response.status_code}: {response.text[:200]}"
            if response.status_code < 500:
                break
        if wait is not None:
            sleep(wait)
    raise LineError(f"LINE broadcast failed: {outcome}")


def run_alerts(
    consumer: Any,
    deserializers: Mapping[str, Deserializer],
    send: Callable[[Alert], bool],
    load_context: Callable[[], MarketContext | None],
    now: datetime,
    commit: bool = True,
    idle_seconds: float = IDLE_SECONDS,
) -> list[Alert]:
    """One batch: poll, send one alert per effective date, then commit."""
    messages = poll_batch(consumer, MAX_MESSAGES, idle_seconds)
    batch = split(messages, deserializers, now)
    if batch.dead:
        # The bronze consumer reads the same messages and owns the dead-letter topic.
        print(f"skipped {len(batch.dead)} bad message(s)", flush=True)
    grouped = announcements(
        batch.rows.get(PUMP_PRICE_CHANGED.name, []), now.astimezone(BANGKOK).date()
    )
    context = context_or_none(load_context) if grouped else None
    alerts = [
        Alert(retry_key(changes), message_text(effective, changes, context))
        for effective, changes in grouped.items()
    ]
    for alert in alerts:
        print("alert sent" if send(alert) else "not sent: already accepted, or dry run", flush=True)
    if messages and commit:
        consumer.commit(asynchronous=False)
    return alerts


def connect() -> tuple[Any, dict[str, Deserializer]]:
    from confluent_kafka import Consumer
    from confluent_kafka.schema_registry.avro import AvroDeserializer

    from streaming import events
    from streaming.config import kafka_config, schema_registry
    from streaming.produce import SCHEMAS

    topic = PUMP_PRICE_CHANGED.name
    consumer = Consumer(
        {
            **kafka_config(),
            "group.id": ALERT_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    reader_schema = events.schema_text(SCHEMAS[topic])
    return consumer, {topic: AvroDeserializer(schema_registry(), reader_schema)}


def main() -> None:
    from dotenv import load_dotenv

    from ingestion.lake import warehouse_url

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="print, do not send or commit")
    args = parser.parse_args()
    load_dotenv()
    # Checked before polling, so a missing token fails at once.
    token = "" if args.dry_run else required("LINE_CHANNEL_ACCESS_TOKEN")

    consumer, deserializers = connect()
    try:
        with httpx.Client(timeout=30) as client:
            alerts = run_alerts(
                consumer,
                deserializers,
                send=(lambda alert: False)
                if args.dry_run
                else (lambda alert: broadcast(client, token, alert)),
                load_context=lambda: market_context(warehouse_url()),
                now=datetime.now(UTC),
                commit=not args.dry_run,
            )
    finally:
        consumer.close()
    if args.dry_run:
        for alert in alerts:
            print(alert.text, flush=True)
    print(f"{len(alerts)} alert(s)", flush=True)


if __name__ == "__main__":
    main()
