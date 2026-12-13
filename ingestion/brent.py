"""Brent crude futures (BZ=F) daily bars from Yahoo Finance into bronze.brent_daily.

Yahoo quotes are delayed and the latest bar changes until the session closes, so the load
upserts on (symbol, trade_date): re-running the same day replaces that day's bar.

    uv run python -m ingestion.brent [--period 1mo]
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt

from ingestion.contracts import check_fields, check_not_null
from ingestion.lake import bronze_pipeline, warehouse_url

SOURCE = "brent"
SYMBOL = "BZ=F"
TABLE = "brent_daily"
RAW_FIELDS = frozenset({"Date", "Open", "High", "Low", "Close", "Volume"})
PRICE_FIELDS = ("Open", "High", "Low", "Close")

COLUMNS: dict[str, dict[str, Any]] = {
    "symbol": {"data_type": "text", "nullable": False},
    "trade_date": {"data_type": "date", "nullable": False},
    "open_usd": {"data_type": "double"},
    "high_usd": {"data_type": "double"},
    "low_usd": {"data_type": "double"},
    "close_usd": {"data_type": "double"},
    "volume": {"data_type": "bigint"},
    "fetched_at_utc": {"data_type": "timestamp", "nullable": False},
}


def fetch_raw(period: str = "1mo") -> list[dict[str, Any]]:
    """Daily bars as records shaped like tests/fixtures/brent.json ``payload``."""
    import yfinance as yf

    frame = yf.Ticker(SYMBOL).history(period=period, interval="1d").reset_index()
    frame["Date"] = frame["Date"].astype(str)
    return frame[sorted(RAW_FIELDS)].to_dict(orient="records")


def validate(records: list[Mapping[str, Any]]) -> None:
    check_fields(SOURCE, records, RAW_FIELDS)
    check_not_null(SOURCE, records, ("Date", *PRICE_FIELDS))


def trade_date(raw: str) -> date:
    # Yahoo stamps bars at midnight exchange time ("2026-11-12 00:00:00-05:00"); the date part
    # is the trading day. Converting to UTC first would shift it.
    return date.fromisoformat(raw[:10])


def to_bronze(
    records: Iterable[Mapping[str, Any]], fetched_at_utc: datetime
) -> list[dict[str, Any]]:
    rows = []
    for record in records:
        rows.append(
            {
                "symbol": SYMBOL,
                "trade_date": trade_date(record["Date"]),
                # Yahoo serves float32 values (92.51000213623047); futures tick at 0.01 USD.
                "open_usd": round(float(record["Open"]), 2),
                "high_usd": round(float(record["High"]), 2),
                "low_usd": round(float(record["Low"]), 2),
                "close_usd": round(float(record["Close"]), 2),
                "volume": int(record["Volume"]) if record["Volume"] is not None else None,
                "fetched_at_utc": fetched_at_utc,
            }
        )
    return rows


def brent_daily(records: list[Mapping[str, Any]], fetched_at_utc: datetime):
    validate(records)
    rows = to_bronze(records, fetched_at_utc)

    @dlt.resource(
        name=TABLE,
        primary_key=("symbol", "trade_date"),
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=COLUMNS,
    )
    def resource():
        yield rows

    return resource()


def load(
    records: list[Mapping[str, Any]],
    warehouse: str,
    fetched_at_utc: datetime | None = None,
    pipelines_dir: Path | None = None,
) -> Any:
    pipeline = bronze_pipeline("brent", warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(brent_daily(records, stamp))


def main() -> None:
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--period", default="1mo", help="yfinance period, e.g. 5d, 1mo, 1y")
    args = parser.parse_args()
    load_dotenv()
    print(load(fetch_raw(args.period), warehouse_url()))


if __name__ == "__main__":
    main()
