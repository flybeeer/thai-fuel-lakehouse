"""Cut a small JSON fixture out of the EPPO retail price workbook.

The workbook is public data but ~300 KB of legacy .xls; tests only need the header, a few
month blocks and the edge cases. Rows go through ingestion.eppo.read_sheet, so the fixture is
exactly what the parser sees (empty and #DIV/0! cells are null).

    uv run python -m scripts.make_eppo_fixture data/eppo/P09.xls
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from ingestion.eppo import label, read_sheet
from scripts.spike_sources import FIXTURES, envelope, save_fixture


def pick_rows(rows: list[list]) -> list[int]:
    """Header, then blocks for: 2003 (sparse products), 2018 (year summary with #DIV/0!), the
    2020-10 diesel rename, the lowercase "-Dec" label, the latest month, and the footnotes."""
    labels = [label(row) for row in rows]
    data_start = next(i for i, text in enumerate(labels) if re.match(r"^\d{4}", text))
    picked = set(range(data_start))  # title and header rows

    def block(start: int) -> None:
        picked.update(range(start, min(start + 3, len(rows))))

    def first(pattern: str, after: int = 0) -> int:
        return next(i for i in range(after, len(rows)) if re.match(pattern, labels[i]))

    y2003 = first(r"^2003")
    block(y2003)
    block(first(r"^-JAN", y2003))
    block(first(r"^-FEB", y2003))
    y2018 = first(r"^2018")
    block(y2018)
    block(first(r"^-JAN", y2018))
    y2020 = first(r"^2020")
    block(y2020)
    block(first(r"^-SEP", y2020))
    block(first(r"^-OCT", y2020))
    lowercase = next((i for i, row in enumerate(rows) if str(row[0]).strip().startswith("-Dec")))
    year_before = max(i for i in range(lowercase) if re.match(r"^\d{4}", labels[i]))
    block(year_before)
    block(lowercase)
    last_month = max(i for i, text in enumerate(labels) if re.match(r"^-[A-Z]{3}", text))
    last_year = max(i for i in range(last_month) if re.match(r"^\d{4}", labels[i]))
    block(last_year)
    block(last_month)
    picked.update(range(last_month + 3, len(rows)))  # footnotes
    return sorted(picked)


def main(path: Path) -> None:
    rows = read_sheet(path)
    sample = [rows[i] for i in pick_rows(rows)]
    doc = envelope("eppo_p09", sample, f"{path.name}, rows cut by scripts/make_eppo_fixture.py")
    out = save_fixture("eppo_p09_sample", doc, FIXTURES)
    print(f"{len(sample)} of {len(rows)} rows -> {out}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
