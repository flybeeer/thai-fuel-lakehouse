"""Delete the EPPO bronze rows that did not come from the open data catalog (ADR-017).

Dry run by default: lists the rows. With --apply, deletes them. The bucket keeps no deleted
objects, so the rows can only come back by loading P09.xls again.

    uv run python -m scripts.drop_eppo_workbook_rows [--apply]
"""

from __future__ import annotations

import argparse
from collections import Counter

from dotenv import load_dotenv

from ingestion import eppo
from ingestion.lake import warehouse_url


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="delete the rows, not only list them")
    args = parser.parse_args()
    load_dotenv(".env")
    rows = eppo.rows_not_from_catalog(warehouse_url(), apply=args.apply)
    groups = Counter((row["source_file"], f"{row['price_month']:%Y-%m}") for row in rows)
    for (source, month), count in sorted(groups.items()):
        print(f"{source} {month}: {count} rows")
    verb = "deleted" if args.apply else "would delete"
    print(f"{verb} {len(rows)} rows")


if __name__ == "__main__":
    main()
