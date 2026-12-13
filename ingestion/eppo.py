"""EPPO monthly retail fuel prices in Bangkok (2003-present) into bronze.eppo_retail_price_monthly.

Source: EPPO energy statistics, petroleum prices, "Retail Price of Petroleum Products in
Bangkok" (P09.xls; the sheet itself is titled TABLE 9). eppo.go.th refuses scripted downloads
(HTTP 403), so the workbook is downloaded in a browser and loaded from a local path; it is a
one-off history backfill, daily prices come from Bangchak.

Layout: a title, three header rows, then per year a summary block and per month three rows,
(MIN), (WT.AVG) and (MAX). Year summaries are skipped (they contain #DIV/0! cells and can be
derived). One row per (month, product) is written; re-loading a newer workbook upserts.

    uv run python -m ingestion.eppo --file data/eppo/P09.xls
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt

from ingestion.contracts import SchemaChangedError
from ingestion.lake import bronze_pipeline, warehouse_url

SOURCE = "eppo"
TABLE = "eppo_retail_price_monthly"
TITLE = "RETAIL PRICE OF PETROLEUM PRODUCTS IN BANGKOK"
HEADER_ROWS = (3, 4, 5)
MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")

# Column index -> (header as printed in rows 3-5, normalized; product code). The header is part
# of the contract: if EPPO inserts or moves a column, the load stops instead of mislabelling.
# Diesel naming changed on 2020-10-01 (sheet footnote **): "HSD" became "HSD (B7)" and the
# former "HSD (B10)" became plain "HSD". Codes follow the blend, which is stable.
# Column 20 has no header (values look like NGV, THB/kg) and is not loaded.
PRODUCT_COLUMNS: dict[int, tuple[str, str]] = {
    1: ("GASOLINE ULG 95.0", "gasoline_95"),
    2: ("UGR 91.0", "gasoline_91"),
    3: ("GASOHOL 95 (E10)", "gasohol_95_e10"),
    4: ("(E20)", "gasohol_e20"),
    5: ("(E85)", "gasohol_e85"),
    6: ("GASOHOL 91.0", "gasohol_91_e10"),
    7: ("2.KEROSENE", "kerosene"),
    8: ("DIESEL HSD B7", "diesel_b7"),
    9: ("HSD", "diesel_b10"),
    10: ("HSD B20", "diesel_b20"),
    11: ("HSD PREMIUM", "diesel_premium"),
    12: ("B5", "diesel_b5"),
    13: ("LSD", "diesel_lsd"),
    14: ("4. FUEL OIL 600 (2%S)", "fuel_oil_600_2s"),
    15: ("1500 (2%S)", "fuel_oil_1500_2s"),
    16: ("LOW INCOME HOUSEHOLD", "lpg_low_income_household"),
    17: ("LPG COOKING", "lpg_cooking"),
    18: ("INDUSTRY", "lpg_industry"),
    19: ("AUTOBILE", "lpg_auto"),
}

YEAR_LABEL = re.compile(r"^(\d{4})\s*\(MIN\)?$")
MONTH_LABEL = re.compile(r"^-([A-Z]{3})\s*\(MIN\)$")

COLUMNS: dict[str, dict[str, Any]] = {
    "price_month": {"data_type": "date", "nullable": False},
    "product_code": {"data_type": "text", "nullable": False},
    "product_header": {"data_type": "text", "nullable": False},
    "min_thb": {"data_type": "double"},
    "wavg_thb": {"data_type": "double"},
    "max_thb": {"data_type": "double"},
    "source_file": {"data_type": "text", "nullable": False},
    "fetched_at_utc": {"data_type": "timestamp", "nullable": False},
}

Row = Sequence[Any]


@dataclass(frozen=True)
class MonthBlock:
    month: date
    min_row: Row
    wavg_row: Row
    max_row: Row


def read_sheet(path: Path) -> list[list[Any]]:
    """First sheet as rows of Python values; empty and error cells (#DIV/0!) become None."""
    import xlrd

    sheet = xlrd.open_workbook(str(path)).sheet_by_index(0)
    keep = (xlrd.XL_CELL_NUMBER, xlrd.XL_CELL_TEXT)
    return [
        [
            sheet.cell_value(r, c) if sheet.cell_type(r, c) in keep else None
            for c in range(sheet.ncols)
        ]
        for r in range(sheet.nrows)
    ]


def normalize(value: Any) -> str:
    text = "" if value is None else str(value)
    return re.sub(r"\s+", " ", text.replace("*", "").upper()).strip()


def cell(row: Row, index: int) -> Any:
    return row[index] if index < len(row) else None


def column_header(rows: Sequence[Row], index: int) -> str:
    parts = (normalize(cell(rows[r], index)) for r in HEADER_ROWS)
    return " ".join(part for part in parts if part)


def validate_layout(rows: Sequence[Row]) -> None:
    if len(rows) <= max(HEADER_ROWS):
        raise SchemaChangedError(f"{SOURCE}: sheet has only {len(rows)} rows")
    title = " ".join(normalize(cell(row, 0)) for row in rows[:3])
    if TITLE not in title:
        raise SchemaChangedError(f"{SOURCE}: title {title!r} is not the Bangkok retail table")
    for index, (expected, code) in PRODUCT_COLUMNS.items():
        actual = column_header(rows, index)
        if actual != expected:
            raise SchemaChangedError(
                f"{SOURCE}: column {index} ({code}) header is {actual!r}, expected {expected!r}"
            )


def label(row: Row) -> str:
    return normalize(cell(row, 0))


def month_blocks(rows: Sequence[Row]) -> list[MonthBlock]:
    """Walk the label column; each (MIN) row must be followed by (WT.AVG) and (MAX)."""
    blocks: list[MonthBlock] = []
    year: int | None = None
    for index, row in enumerate(rows):
        text = label(row)
        year_match = YEAR_LABEL.match(text)
        month_match = MONTH_LABEL.match(text)
        if year_match:
            year = int(year_match.group(1))
        if not (year_match or month_match):
            continue
        following = [label(rows[i]) if i < len(rows) else "" for i in (index + 1, index + 2)]
        if not (following[0].startswith("(WT.AVG") and following[1].startswith("(MAX")):
            raise SchemaChangedError(
                f"{SOURCE}: row {index} {text!r} is not followed by (WT.AVG) and (MAX)"
            )
        if month_match:
            if year is None:
                raise SchemaChangedError(f"{SOURCE}: month row {index} before any year row")
            month = MONTHS.index(month_match.group(1)) + 1
            blocks.append(MonthBlock(date(year, month, 1), row, rows[index + 1], rows[index + 2]))
    if not blocks:
        raise SchemaChangedError(f"{SOURCE}: no month rows found")
    months = [block.month for block in blocks]
    if months != sorted(set(months)):
        raise SchemaChangedError(f"{SOURCE}: months are duplicated or out of order")
    return blocks


def price(value: Any) -> float | None:
    if value is None or value == "":
        return None
    if not isinstance(value, int | float):
        raise SchemaChangedError(f"{SOURCE}: non-numeric price {value!r}")
    # Monthly averages carry spreadsheet noise (31.3109677419...); 4 decimals keep satang-level
    # averages exact enough for analysis.
    return round(float(value), 4)


def to_bronze(
    rows: Sequence[Row], source_file: str, fetched_at_utc: datetime
) -> list[dict[str, Any]]:
    validate_layout(rows)
    records = []
    for block in month_blocks(rows):
        for index, (header, code) in PRODUCT_COLUMNS.items():
            values = [price(cell(r, index)) for r in (block.min_row, block.wavg_row, block.max_row)]
            if all(value is None for value in values):
                continue  # product not sold that month
            records.append(
                {
                    "price_month": block.month,
                    "product_code": code,
                    "product_header": header,
                    "min_thb": values[0],
                    "wavg_thb": values[1],
                    "max_thb": values[2],
                    "source_file": source_file,
                    "fetched_at_utc": fetched_at_utc,
                }
            )
    return records


def eppo_retail_price_monthly(rows: Sequence[Row], source_file: str, fetched_at_utc: datetime):
    records = to_bronze(rows, source_file, fetched_at_utc)

    @dlt.resource(
        name=TABLE,
        primary_key=("price_month", "product_code"),
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=COLUMNS,
    )
    def resource():
        yield records

    return resource()


def load(
    rows: Sequence[Row],
    source_file: str,
    warehouse: str,
    fetched_at_utc: datetime | None = None,
    pipelines_dir: Path | None = None,
) -> Any:
    pipeline = bronze_pipeline("eppo", warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(eppo_retail_price_monthly(rows, source_file, stamp))


def main() -> None:
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--file", type=Path, required=True, help="Path to the downloaded P09.xls")
    args = parser.parse_args()
    load_dotenv()
    print(load(read_sheet(args.file), args.file.name, warehouse_url()))


if __name__ == "__main__":
    main()
