"""Load Bangchak pump prices from 2026-01-09 to 2026-12-12 into bronze (ADR-019).

Reads every commit of history.json in a local clone of the owner's thai-gas-price-notify
repository. Dry run by default: prints what it would load. With --apply, upserts the rows into
bronze.bangchak_price_snapshot; running it twice changes nothing.

    gh repo clone flybeeer/thai-gas-price-notify <dir>
    uv run python -m scripts.backfill_bangchak --repo <dir> [--apply]
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

from dotenv import load_dotenv

from ingestion import bangchak_backfill
from ingestion.lake import warehouse_url


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, required=True, help="clone of thai-gas-price-notify")
    parser.add_argument("--apply", action="store_true", help="load the rows, not only list them")
    args = parser.parse_args()

    days = bangchak_backfill.days_from_history(args.repo)
    rows = bangchak_backfill.to_bronze(days)
    dates = sorted({row["snapshot_date"] for row in rows})
    print(f"{len(days)} days in the notifier's history, {len(dates)} in range")
    print(f"{dates[0]} .. {dates[-1]}, {len(rows)} rows")
    for product, count in sorted(Counter(row["product_name"] for row in rows).items()):
        print(f"  {product}: {count} days")
    if args.apply:
        load_dotenv(".env")
        print(bangchak_backfill.load(rows, warehouse_url()))
    else:
        print("dry run: nothing loaded")


if __name__ == "__main__":
    main()
