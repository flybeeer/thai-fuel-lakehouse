"""Bangchak pump prices into bronze.bangchak_price_snapshot.

The endpoint is unofficial and fragile (see CLAUDE.md): its URL and headers come only from
.env, and the contract check stops the load on any change to the fields we use.

Each fetch is stored as a snapshot keyed by (snapshot_date, product_name). "Yesterday", "today"
and "tomorrow" are relative to the day Bangchak served the page, so bronze keeps them as served;
silver derives effective-dated prices (SCD2). The PriceDif* fields are not loaded: they disagree
with the prices (0.00 next to a 0.70 drop in the recorded sample), so silver computes changes.

Fetch at most a few times a day.

    uv run python -m ingestion.bangchak
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import dlt
import httpx

from ingestion.contracts import SchemaChangedError, check_not_null, check_required_fields
from ingestion.lake import bronze_pipeline, warehouse_url

SOURCE = "bangchak"
TABLE = "bangchak_price_snapshot"
BANGKOK = ZoneInfo("Asia/Bangkok")
TIMEOUT = httpx.Timeout(20.0)

HEADER_FIELDS = frozenset(
    {"OilPriceID", "OilDateNow", "OilPriceDate", "OilPriceTime", "OilRemark2", "OilList"}
)
PRODUCT_FIELDS = frozenset({"OilName", "PriceYesterday", "PriceToday", "PriceTomorrow"})

COLUMNS: dict[str, dict[str, Any]] = {
    "snapshot_date": {"data_type": "date", "nullable": False},
    "product_name": {"data_type": "text", "nullable": False},
    "price_yesterday_thb": {"data_type": "double"},
    "price_today_thb": {"data_type": "double"},
    "price_tomorrow_thb": {"data_type": "double"},
    "announced_at_utc": {"data_type": "timestamp"},
    "oil_price_id": {"data_type": "bigint"},
    "effective_note": {"data_type": "text"},
    "fetched_at_utc": {"data_type": "timestamp", "nullable": False},
    # Set only on rows loaded from Bangchak's price history page (ADR-019); null when fetched.
    "backfill_source": {"data_type": "text"},
}


def fetch_raw() -> list[dict[str, Any]]:
    """Response body, shaped like tests/fixtures/bangchak.json ``payload``."""
    headers = {
        "Referer": os.environ["BANGCHAK_REFERER"],
        "Origin": os.environ["BANGCHAK_ORIGIN"],
    }
    response = httpx.get(os.environ["BANGCHAK_PRICE_URL"], headers=headers, timeout=TIMEOUT)
    response.raise_for_status()
    return response.json()


def thai_date(value: str) -> date:
    """Bangchak writes dates as dd/mm/yyyy in the Gregorian calendar."""
    day, month, year = (int(part) for part in value.split("/"))
    if year > 2400:
        # Guard against a switch to the Buddhist era (2569 = 2026) slipping through as a date.
        raise SchemaChangedError(f"{SOURCE}: year {year} looks like Buddhist era")
    return date(year, month, day)


def unpack(payload: Any) -> tuple[Mapping[str, Any], list[Mapping[str, Any]]]:
    """Return (header, products), failing loudly if the envelope moved."""
    if not isinstance(payload, list) or len(payload) != 1 or not isinstance(payload[0], dict):
        raise SchemaChangedError(f"{SOURCE}: expected a one-item list, got {type(payload)}")
    header = payload[0]
    check_required_fields(SOURCE, [header], HEADER_FIELDS)
    try:
        # OilList is a JSON document inside a string field.
        products = json.loads(header["OilList"])
    except (TypeError, json.JSONDecodeError) as exc:
        raise SchemaChangedError(f"{SOURCE}: OilList is not a JSON string: {exc}") from exc
    if not isinstance(products, list) or not products:
        raise SchemaChangedError(f"{SOURCE}: OilList is empty or not a list")
    return header, products


def validate(payload: Any) -> None:
    header, products = unpack(payload)
    check_not_null(SOURCE, [header], ("OilDateNow", "OilPriceDate", "OilPriceTime"))
    check_required_fields(SOURCE, products, PRODUCT_FIELDS)
    check_not_null(SOURCE, products, ("OilName", "PriceToday"))
    names = [product["OilName"] for product in products]
    if len(names) != len(set(names)):
        raise SchemaChangedError(f"{SOURCE}: duplicate product names {sorted(names)}")
    thai_date(header["OilDateNow"])


def announced_at_utc(header: Mapping[str, Any]) -> datetime:
    local_day = thai_date(header["OilPriceDate"])
    hour, minute = (int(part) for part in header["OilPriceTime"].split(":"))
    local = datetime(local_day.year, local_day.month, local_day.day, hour, minute, tzinfo=BANGKOK)
    return local.astimezone(UTC)


def price(value: Any) -> float | None:
    return round(float(value), 2) if value is not None else None


def to_bronze(payload: Any, fetched_at_utc: datetime) -> list[dict[str, Any]]:
    header, products = unpack(payload)
    snapshot_date = thai_date(header["OilDateNow"])
    announced = announced_at_utc(header)
    return [
        {
            "snapshot_date": snapshot_date,
            "product_name": product["OilName"].strip(),
            "price_yesterday_thb": price(product["PriceYesterday"]),
            "price_today_thb": price(product["PriceToday"]),
            "price_tomorrow_thb": price(product["PriceTomorrow"]),
            "announced_at_utc": announced,
            "oil_price_id": header["OilPriceID"],
            "effective_note": header["OilRemark2"],
            "fetched_at_utc": fetched_at_utc,
        }
        for product in products
    ]


def bangchak_price_snapshot(payload: Any, fetched_at_utc: datetime):
    validate(payload)
    rows = to_bronze(payload, fetched_at_utc)

    @dlt.resource(
        name=TABLE,
        primary_key=("snapshot_date", "product_name"),
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=COLUMNS,
    )
    def resource():
        yield rows

    return resource()


def load(
    payload: Any,
    warehouse: str,
    fetched_at_utc: datetime | None = None,
    pipelines_dir: Path | None = None,
) -> Any:
    pipeline = bronze_pipeline("bangchak", warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(bangchak_price_snapshot(payload, stamp))


def main() -> None:
    from dotenv import load_dotenv

    load_dotenv()
    print(load(fetch_raw(), warehouse_url()))


if __name__ == "__main__":
    main()
