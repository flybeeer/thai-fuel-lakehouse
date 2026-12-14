"""Event records and their Avro schemas.

Producers build plain dicts here; the Avro serializer checks them against the schema in
streaming/schemas/ and registers it in Karapace under ``<topic>-value``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Any

import fastavro

SCHEMA_DIR = Path(__file__).parent / "schemas"


@cache
def schema_text(name: str) -> str:
    return (SCHEMA_DIR / f"{name}.avsc").read_text(encoding="utf-8")


@cache
def parsed_schema(name: str) -> Any:
    return fastavro.parse_schema(json.loads(schema_text(name)))


def is_valid(name: str, record: Mapping[str, Any]) -> bool:
    return fastavro.validation.validate(record, parsed_schema(name), raise_errors=False)


def event_id(*parts: object) -> str:
    """Deterministic id, so a re-sent event lands on the same bronze row."""
    return hashlib.sha256("|".join(str(part) for part in parts).encode("utf-8")).hexdigest()


def market_tick(
    symbol: str,
    price: float,
    currency: str,
    observed_at: datetime,
    produced_at: datetime,
) -> dict[str, Any]:
    return {
        "event_id": event_id(symbol, observed_at.isoformat()),
        "symbol": symbol,
        "price": float(price),
        "currency": currency,
        "observed_at": observed_at,
        "source": "yahoo",
        "produced_at": produced_at,
    }


def pump_price_changed(snapshot_row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The change Bangchak announced in one bronze snapshot row, or None if there is none.

    Bangchak shows "tomorrow" next to "today"; when they differ, a new price starts the next
    day. The previous-day price is not used (see bangchak_pump_price_history).
    """
    today = snapshot_row["price_today_thb"]
    tomorrow = snapshot_row["price_tomorrow_thb"]
    if today is None or tomorrow is None or round(tomorrow - today, 2) == 0:
        return None
    effective: date = snapshot_row["snapshot_date"] + timedelta(days=1)
    return {
        "event_id": event_id(snapshot_row["product_name"], effective.isoformat(), tomorrow),
        "product_name": snapshot_row["product_name"],
        "previous_price_thb": today,
        "new_price_thb": tomorrow,
        "change_thb": round(tomorrow - today, 2),
        "effective_date": effective,
        "announced_at": snapshot_row["announced_at_utc"],
        "oil_price_id": snapshot_row["oil_price_id"],
        "observed_at": snapshot_row["fetched_at_utc"],
    }
