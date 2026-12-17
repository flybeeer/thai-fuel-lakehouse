"""Cut a small JSON fixture out of EPPO's retail price CSV.

The file is open data (DGA Open Government License, ADR-016) but holds 11,000 rows; tests need a
few months that cover the edge cases: 2003 (products not sold yet), 2018, the 2020-10 diesel
rename, 2023-12, and the latest month. The payload is what ingestion.eppo.fetch_raw returns.

    uv run python -m scripts.make_eppo_fixture
"""

from __future__ import annotations

import csv
import io
from datetime import date

from ingestion.eppo import HEADER, fetch_raw, latest_month, month_of, read_rows
from scripts.spike_sources import envelope, save_fixture

MONTHS = [
    date(2003, 1, 1),
    date(2003, 2, 1),
    date(2018, 1, 1),
    date(2020, 9, 1),
    date(2020, 10, 1),
    date(2023, 12, 1),
]


def cut(text: str, months: set[date]) -> str:
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=HEADER, lineterminator="\n")
    writer.writeheader()
    writer.writerows(row for row in read_rows(text) if month_of(row) in months)
    return out.getvalue()


def main() -> None:
    payload = fetch_raw()
    months = {*MONTHS, latest_month(payload)}
    payload["csv"] = cut(payload["csv"], months)
    note = f"catalog.eppo.go.th {payload['dataset']}, cut to {len(months)} months"
    print(save_fixture("eppo", envelope("eppo", payload, note)))


if __name__ == "__main__":
    main()
