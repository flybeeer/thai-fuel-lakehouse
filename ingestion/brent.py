"""Europe Brent spot price per day from the US EIA into bronze.brent_spot_daily (ADR-014).

EIA publishes the whole history since 1987 as one workbook, without an API key, and adds about a
week of prices every Wednesday. EIA can revise past days, so the load upserts on
(series, price_date) over a window that covers several releases.

    uv run python -m ingestion.brent                       # the last 45 days
    uv run python -m ingestion.brent --since 2003-01-01    # backfill
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt
import httpx

from ingestion.contracts import SchemaChangedError
from ingestion.lake import bronze_pipeline, warehouse_url

SOURCE = "brent"
URL = "https://www.eia.gov/dnav/pet/hist_xls/RBRTEd.xls"
TIMEOUT = 60.0
SERIES = "RBRTE"
TITLE = "Europe Brent Spot Price FOB (Dollars per Barrel)"
TABLE = "brent_spot_daily"
WINDOW_DAYS = 45
# Prices are up to eight days old before a release, and a holiday can delay one by some days.
MAX_AGE_DAYS = 21

DATA_SHEET = "Data 1"
CONTENTS_SHEET = "Contents"
RELEASE_LABEL = "Release Date:"
FIRST_DATA_ROW = 3

COLUMNS: dict[str, dict[str, Any]] = {
    "series": {"data_type": "text", "nullable": False},
    "price_date": {"data_type": "date", "nullable": False},
    "price_usd": {"data_type": "double", "nullable": False},
    "released_on": {"data_type": "date", "nullable": False},
    "fetched_at_utc": {"data_type": "timestamp", "nullable": False},
}


class StaleSourceError(RuntimeError):
    """EIA still answers, but its newest price is too old to be a normal release gap."""


def fetch_raw() -> dict[str, Any]:
    """The workbook as a record shaped like tests/fixtures/brent.json ``payload``."""
    response = httpx.get(URL, timeout=TIMEOUT, follow_redirects=True)
    response.raise_for_status()
    return read_workbook(response.content)


def read_workbook(content: bytes) -> dict[str, Any]:
    import xlrd

    book = xlrd.open_workbook(file_contents=content)
    missing = {CONTENTS_SHEET, DATA_SHEET} - set(book.sheet_names())
    if missing:
        raise SchemaChangedError(f"{SOURCE}: workbook has no sheet {sorted(missing)}")
    data = book.sheet_by_name(DATA_SHEET)
    if data.nrows <= FIRST_DATA_ROW or data.ncols != 2:
        raise SchemaChangedError(f"{SOURCE}: data sheet is {data.nrows} x {data.ncols}")

    def iso_date(row: int) -> str | None:
        if data.cell_type(row, 0) != xlrd.XL_CELL_DATE:
            return None
        return xlrd.xldate_as_datetime(data.cell_value(row, 0), book.datemode).date().isoformat()

    return {
        "released_on": release_date(book.sheet_by_name(CONTENTS_SHEET)),
        "series": data.cell_value(1, 1),
        "title": data.cell_value(2, 1),
        "prices": [
            [
                iso_date(row),
                data.cell_value(row, 1) if data.cell_type(row, 1) == xlrd.XL_CELL_NUMBER else None,
            ]
            for row in range(FIRST_DATA_ROW, data.nrows)
        ],
    }


def release_date(contents: Any) -> str:
    for row in range(contents.nrows):
        if contents.cell_value(row, 1) == RELEASE_LABEL:
            return datetime.strptime(contents.cell_value(row, 2), "%m/%d/%Y").date().isoformat()
    raise SchemaChangedError(f"{SOURCE}: no {RELEASE_LABEL!r} in the workbook")


def validate(payload: Mapping[str, Any]) -> None:
    if (payload["series"], payload["title"]) != (SERIES, TITLE):
        raise SchemaChangedError(
            f"{SOURCE}: workbook holds {payload['series']!r} {payload['title']!r}, "
            f"expected {SERIES!r} {TITLE!r}"
        )
    for index, (day, price) in enumerate(payload["prices"]):
        if day is None or price is None:
            raise SchemaChangedError(f"{SOURCE}: row {index} has date={day!r} price={price!r}")
    days = [day for day, _ in payload["prices"]]
    if not days or days != sorted(set(days)):
        raise SchemaChangedError(f"{SOURCE}: days are missing, duplicated or out of order")


def latest_price_date(payload: Mapping[str, Any]) -> date:
    return date.fromisoformat(payload["prices"][-1][0])


def check_recent(payload: Mapping[str, Any], today: date) -> None:
    """The freshness check only sees when we loaded, so a frozen workbook would go unnoticed."""
    latest = latest_price_date(payload)
    if today - latest > timedelta(days=MAX_AGE_DAYS):
        raise StaleSourceError(f"{SOURCE}: newest price is of {latest}, today is {today}")


def to_bronze(
    payload: Mapping[str, Any], fetched_at_utc: datetime, since: date | None = None
) -> list[dict[str, Any]]:
    released_on = date.fromisoformat(payload["released_on"])
    return [
        {
            "series": payload["series"],
            "price_date": date.fromisoformat(day),
            "price_usd": float(price),
            "released_on": released_on,
            "fetched_at_utc": fetched_at_utc,
        }
        for day, price in payload["prices"]
        if since is None or date.fromisoformat(day) >= since
    ]


def brent_spot_daily(payload: Mapping[str, Any], fetched_at_utc: datetime, since: date | None):
    validate(payload)
    rows = to_bronze(payload, fetched_at_utc, since)

    @dlt.resource(
        name=TABLE,
        primary_key=("series", "price_date"),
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
    since: date | None = None,
) -> Any:
    pipeline = bronze_pipeline("brent_spot", warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(brent_spot_daily(payload, stamp, since))


def window_start(today: date) -> date:
    return today - timedelta(days=WINDOW_DAYS)


def main() -> None:
    from dotenv import load_dotenv

    today = datetime.now(UTC).date()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--since",
        type=date.fromisoformat,
        default=window_start(today),
        help="first price date to load, e.g. 2003-01-01 (default: 45 days ago)",
    )
    args = parser.parse_args()
    load_dotenv()
    payload = fetch_raw()
    validate(payload)
    check_recent(payload, today)
    print(load(payload, warehouse_url(), since=args.since))


if __name__ == "__main__":
    main()
