"""Bank of Thailand daily USD/THB reference rate into bronze.bot_fx_daily.

Weighted-average interbank rate (DAILY_REF_RATE), published every business day at 18:00
Bangkok time. No rows exist for Thai bank holidays. The load upserts on rate_date so a window
can be re-fetched safely, and BOT corrections replace the earlier value.

    uv run python -m ingestion.bot_fx [--days 30 | --start 2003-01-01 [--end 2024-12-31]]

A backfill from 2003 is ~290 requests and takes about 1.5 hours because of the rate limit.
"""

from __future__ import annotations

import argparse
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt
import httpx

from ingestion.contracts import SchemaChangedError, check_fields, check_not_null
from ingestion.lake import bronze_pipeline, warehouse_url

SOURCE = "bot_fx"
TABLE = "bot_fx_daily"
RAW_FIELDS = frozenset({"period", "rate"})
# The value is only THB per 1 USD while the header says so; some BOT series quote per 100 units.
UNIT_PATTERN = re.compile(r"Baht\s*/\s*1\s*Unit", re.IGNORECASE)
TIMEOUT = httpx.Timeout(20.0)
# Gateway limits, found by probing on 2026-12-13 (not in the docs): a request may span at most
# 31 days, and the Exchange Rates plan allows 200 calls per hour.
MAX_DAYS = 31
MIN_INTERVAL_SECONDS = 19.0

COLUMNS: dict[str, dict[str, Any]] = {
    "rate_date": {"data_type": "date", "nullable": False},
    "thb_per_usd": {"data_type": "double", "nullable": False},
    "source_last_updated": {"data_type": "date"},
    "fetched_at_utc": {"data_type": "timestamp", "nullable": False},
}


def fetch_raw(start: date, end: date) -> dict[str, Any]:
    """Full JSON response, shaped like tests/fixtures/bot_fx.json ``payload``."""
    url = os.environ["BOT_FX_URL"]
    # Gateway since 2025-09-17: the raw key goes in Authorization, no "Bearer" prefix.
    headers = {"Authorization": os.environ["BOT_API_KEY"], "accept": "application/json"}
    params = {"start_period": start.isoformat(), "end_period": end.isoformat()}
    response = httpx.get(url, params=params, headers=headers, timeout=TIMEOUT)
    response.raise_for_status()
    return response.json()


def unpack(payload: Mapping[str, Any]) -> tuple[Mapping[str, Any], list[Mapping[str, Any]]]:
    """Return (data_header, data_detail), failing loudly if the envelope moved."""
    try:
        data = payload["result"]["data"]
        header, detail = data["data_header"], data["data_detail"]
    except (KeyError, TypeError) as exc:
        raise SchemaChangedError(f"{SOURCE}: response envelope changed, missing {exc}") from exc
    if not isinstance(detail, list):
        raise SchemaChangedError(f"{SOURCE}: data_detail is {type(detail).__name__}, not list")
    return header, detail


def validate(payload: Mapping[str, Any]) -> None:
    header, detail = unpack(payload)
    unit = str(header.get("report_uoq_name_eng", ""))
    if not UNIT_PATTERN.search(unit):
        raise SchemaChangedError(f"{SOURCE}: unexpected unit {unit!r}")
    check_fields(SOURCE, detail, RAW_FIELDS)
    check_not_null(SOURCE, detail, RAW_FIELDS)


def parse_last_updated(header: Mapping[str, Any]) -> date | None:
    value = header.get("last_updated")
    return date.fromisoformat(value) if value else None


def to_bronze(payload: Mapping[str, Any], fetched_at_utc: datetime) -> list[dict[str, Any]]:
    header, detail = unpack(payload)
    last_updated = parse_last_updated(header)
    return [
        {
            "rate_date": date.fromisoformat(record["period"]),
            # BOT sends the rate as a string ("34.0140000").
            "thb_per_usd": float(record["rate"]),
            "source_last_updated": last_updated,
            "fetched_at_utc": fetched_at_utc,
        }
        for record in detail
    ]


def bot_fx_daily(payload: Mapping[str, Any], fetched_at_utc: datetime):
    validate(payload)
    rows = to_bronze(payload, fetched_at_utc)

    @dlt.resource(
        name=TABLE,
        primary_key="rate_date",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=COLUMNS,
    )
    def resource():
        yield rows

    return resource()


def load(
    payload: Mapping[str, Any],
    warehouse: str,
    fetched_at_utc: datetime | None = None,
    pipelines_dir: Path | None = None,
) -> Any:
    pipeline = bronze_pipeline("bot_fx", warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(bot_fx_daily(payload, stamp))


def window(days: int, today: date) -> tuple[date, date]:
    return today - timedelta(days=days), today


def chunks(start: date, end: date, max_days: int = MAX_DAYS) -> Iterable[tuple[date, date]]:
    """Split a range into requests the gateway accepts (at most 31 days, both ends included)."""
    current = start
    while current <= end:
        stop = min(current + timedelta(days=max_days - 1), end)
        yield current, stop
        current = stop + timedelta(days=1)


def years(start: date, end: date) -> Iterable[tuple[date, date]]:
    """Calendar-year slices, so a long backfill commits to bronze once a year of data is in."""
    for year in range(start.year, end.year + 1):
        yield max(start, date(year, 1, 1)), min(end, date(year, 12, 31))


def fetch_range(
    start: date,
    end: date,
    fetch: Callable[[date, date], dict[str, Any]] = fetch_raw,
    sleep: Callable[[float], None] = time.sleep,
    interval: float = MIN_INTERVAL_SECONDS,
) -> dict[str, Any]:
    """Fetch every 31-day chunk, validating each, and merge them into one payload.

    Calls are spaced to stay under the plan's 200 calls/hour. The header comes from the last
    chunk, which carries the most recent last_updated.
    """
    merged: list[Mapping[str, Any]] = []
    payload: dict[str, Any] = {}
    for index, (chunk_start, chunk_end) in enumerate(chunks(start, end)):
        if index:
            sleep(interval)
        payload = fetch(chunk_start, chunk_end)
        validate(payload)
        merged.extend(unpack(payload)[1])
    header, _ = unpack(payload)
    return {"result": {"data": {"data_header": header, "data_detail": merged}}}


def main() -> None:
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=30, help="Fetch the last N days")
    parser.add_argument("--start", type=date.fromisoformat, help="Backfill start (YYYY-MM-DD)")
    parser.add_argument("--end", type=date.fromisoformat, help="Backfill end, default today")
    args = parser.parse_args()
    load_dotenv()

    today = datetime.now(UTC).date()
    start, end = (args.start, args.end or today) if args.start else window(args.days, today)
    warehouse = warehouse_url()
    for year_start, year_end in years(start, end):
        payload = fetch_range(year_start, year_end)
        rows = len(unpack(payload)[1])
        print(year_start, year_end, f"{rows} rates", load(payload, warehouse), flush=True)


if __name__ == "__main__":
    main()
