"""Oil fund rates and the rest of the price structure per fuel into bronze.offo_price_structure.

Source: the Office of the Oil Fuel Fund (OFFO, สกนช.) publishes "โครงสร้างราคาน้ำมัน" on the
Government Data Catalog under the Open Data Common licence (ADR-020). Each time the oil fund
committee changes its rates, OFFO adds one XLSX file: the price structure in baht per litre for
each fuel, from the refinery price through taxes and the funds to the retail price. The catalog
copies OFFO's files late, from the same day to about three weeks, and none arrived between
2026-11-27 and at least 2026-12-20 while OFFO's own site kept adding them. Its oldest file is
from 2026-04-08.

Layout of the first sheet: a header row that starts "UNIT:BAHT/LITRE", then one row per fuel.
The columns moved over time (a DISCOUNT column comes and goes; the refinery column was once
headed "djvo"), so they are found by their labels, and every row must add up: refinery price,
discount, taxes and funds make the wholesale price. A second sheet holds an old structure and is
ignored. The file's name in the catalog carries the day the committee announced the change;
the sheet's name ("อัตราเงินกองทุนฯ ณ 16 มิ.ย.69", rates as of) carries the day it took effect,
the same day or one or two days later. The sheet's date is used when it has one, the
announcement day otherwise. When two files share an effective date, the one added later wins.

Each run lists the catalog and downloads only the files added to it after the newest file in
bronze, so a batch of late files arriving at once is read in full; ``--all`` reads every file again.

    uv run python -m ingestion.offo [--all]
"""

from __future__ import annotations

import argparse
import io
import re
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt
import duckdb
import httpx
import openpyxl

from ingestion.contracts import SchemaChangedError
from ingestion.lake import bronze_pipeline, duckdb_for, duckdb_path, table_dir, warehouse_url

SOURCE = "offo"
TABLE = "offo_price_structure"
CATALOG = "https://gdcatalog.go.th/"
CATALOG_API = f"{CATALOG}api/3/action/package_show"
DATASET = "gdpublish-oil-fund-rate"
TIMEOUT = httpx.Timeout(60.0)
PAUSE_SECONDS = 1.0

THAI_MONTHS = (
    "มกราคม",
    "กุมภาพันธ์",
    "มีนาคม",
    "เมษายน",
    "พฤษภาคม",
    "มิถุนายน",
    "กรกฎาคม",
    "สิงหาคม",
    "กันยายน",
    "ตุลาคม",
    "พฤศจิกายน",
    "ธันวาคม",
)
THAI_MONTH_ABBREVIATIONS = (
    "ม.ค.",
    "ก.พ.",
    "มี.ค.",
    "เม.ย.",
    "พ.ค.",
    "มิ.ย.",
    "ก.ค.",
    "ส.ค.",
    "ก.ย.",
    "ต.ค.",
    "พ.ย.",
    "ธ.ค.",
)
ANNOUNCED_ON = re.compile(r"(\d{1,2})\s*(" + "|".join(THAI_MONTHS) + r")\s*(25\d\d)")
# The year is two Buddhist-era digits, or missing ("ณ 21 มิ.ย.").
RATES_AS_OF = re.compile(
    r"ณ\s*(\d{1,2})\s*("
    + "|".join(re.escape(month) for month in THAI_MONTH_ABBREVIATIONS)
    + r")\s*(\d\d)?"
)

UNIT_LABEL = "UNIT:BAHT/LITRE"
FUELS = frozenset(
    {
        "ULG",
        "GASOHOL95 E10",
        "GASOHOL91",
        "GASOHOL95 E20",
        "GASOHOL95 E85",
        "H-DIESEL B7",
        "H-DIESEL B20",
        # Every file still carries this row with the March 2025 structure (oil fund 0.87);
        # "H-DIESEL B20" is the current one. Kept in bronze as served, mapped to nothing.
        "H-DIESEL B 20",
    }
)
# A row's parts may differ from its wholesale price by rounding only.
TOLERANCE = 0.02

COLUMNS: dict[str, dict[str, Any]] = {
    "effective_date": {"data_type": "date", "nullable": False},
    "announced_on": {"data_type": "date", "nullable": False},
    "fuel": {"data_type": "text", "nullable": False},
    "ex_refinery_thb": {"data_type": "double"},
    "discount_thb": {"data_type": "double"},
    "excise_tax_thb": {"data_type": "double"},
    "municipal_tax_thb": {"data_type": "double"},
    "oil_fund_thb": {"data_type": "double", "nullable": False},
    "conservation_fund_thb": {"data_type": "double"},
    "wholesale_thb": {"data_type": "double"},
    "retail_thb": {"data_type": "double"},
    "file_name": {"data_type": "text", "nullable": False},
    "source_file": {"data_type": "text", "nullable": False},
    "file_added_at": {"data_type": "text"},
    "fetched_at_utc": {"data_type": "timestamp", "nullable": False},
}


def list_files() -> dict[str, Any]:
    """The catalog's description of the dataset, files oldest first."""
    response = httpx.get(CATALOG_API, params={"id": DATASET}, timeout=TIMEOUT)
    response.raise_for_status()
    package = response.json()["result"]
    files = [r for r in package["resources"] if r.get("format", "").upper() == "XLSX"]
    if not files:
        raise SchemaChangedError(f"{SOURCE}: the dataset lists no XLSX files")
    return {
        "dataset": package["name"],
        "license": package.get("license_title"),
        "files": sorted(files, key=lambda r: r.get("created") or ""),
    }


def latest_file_added(warehouse: str) -> str | None:
    """When the newest file in bronze was added to the catalog; None before the first load.

    New files are told apart by this time, not by address: when two files share an effective
    date, bronze keeps only the later one, and the earlier one's address would look new and
    overwrite it on the next run.
    """
    path = duckdb_path(table_dir(warehouse, TABLE))
    con = duckdb_for(path)
    query = "select max(file_added_at) from iceberg_scan(?, allow_moved_paths := true)"
    try:
        [(latest,)] = con.execute(query, [path]).fetchall()
    except duckdb.Error as error:
        if "Could not guess Iceberg table version" in str(error):
            return None
        raise
    return latest


def fetch_raw(added_after: str | None = None) -> dict[str, Any]:
    """The catalog's files added after ``added_after`` (all when None), oldest first."""
    listing = list_files()
    chosen = [
        file
        for file in listing["files"]
        if added_after is None or (file.get("created") or "") > added_after
    ]
    files = []
    for index, resource in enumerate(chosen):
        if index:
            time.sleep(PAUSE_SECONDS)
        response = httpx.get(resource["url"], timeout=TIMEOUT, follow_redirects=True)
        response.raise_for_status()
        files.append(
            {
                "name": resource["name"],
                "url": resource["url"],
                "created": resource.get("created"),
                "content": response.content,
            }
        )
    return {"dataset": listing["dataset"], "license": listing["license"], "files": files}


def announced_on(file_name: str) -> date:
    match = ANNOUNCED_ON.search(file_name.replace(",", " "))
    if match is None:
        raise SchemaChangedError(f"{SOURCE}: no Thai date in file name {file_name!r}")
    day, month, buddhist_year = match.groups()
    return date(int(buddhist_year) - 543, THAI_MONTHS.index(month) + 1, int(day))


def effective_date(sheet_name: str, announced: date) -> date:
    """The sheet's "rates as of" date, or the announcement day when the sheet has none."""
    match = RATES_AS_OF.search(sheet_name)
    if match is None:
        return announced
    day, month, short_year = match.groups()
    year = 2500 + int(short_year) - 543 if short_year else announced.year
    found = date(year, THAI_MONTH_ABBREVIATIONS.index(month) + 1, int(day))
    if not short_year and found < announced:
        found = found.replace(year=year + 1)  # announced in late December, in force in January
    if not announced - timedelta(days=1) <= found <= announced + timedelta(days=7):
        raise SchemaChangedError(f"{SOURCE}: sheet {sheet_name!r} is far from {announced}")
    return found


def label(value: Any) -> str:
    return str(value).strip().upper() if value is not None else ""


def number(value: Any) -> float | None:
    if value is None or (isinstance(value, str) and value.strip() in ("", "-")):
        return None
    try:
        return round(float(str(value).strip().rstrip("*")), 4)
    except (TypeError, ValueError) as error:
        raise SchemaChangedError(f"{SOURCE}: non-numeric value {value!r}") from error


def header_columns(header: tuple[Any, ...]) -> dict[str, int]:
    """Column index of each part, found by its label and checked for order."""
    labels = [label(cell) for cell in header]
    unit = labels.index(UNIT_LABEL)
    try:
        positions = {
            "municipal_tax_thb": labels.index("M. TAX"),
            "oil_fund_thb": labels.index("OIL"),
            "conservation_fund_thb": labels.index("CONSV."),
            "wholesale_thb": labels.index("WHOLESALE"),
            "retail_thb": labels.index("RETAIL"),
        }
    except ValueError as error:
        raise SchemaChangedError(f"{SOURCE}: header lacks a column: {labels}") from error
    positions["ex_refinery_thb"] = unit + 1
    positions["excise_tax_thb"] = positions["municipal_tax_thb"] - 1
    if labels[positions["excise_tax_thb"]] not in ("TAX", "EXCISE TAX"):
        raise SchemaChangedError(f"{SOURCE}: no excise tax before M. TAX: {labels}")
    if "DISCOUNT" in labels:
        positions["discount_thb"] = labels.index("DISCOUNT")
    order = [
        "ex_refinery_thb",
        "discount_thb",
        "excise_tax_thb",
        "municipal_tax_thb",
        "oil_fund_thb",
        "conservation_fund_thb",
        "wholesale_thb",
        "retail_thb",
    ]
    indexes = [positions[name] for name in order if name in positions]
    if indexes != sorted(indexes):
        raise SchemaChangedError(f"{SOURCE}: columns out of order: {labels}")
    return {"fuel": unit, **positions}


def sheet_name(content: bytes) -> str:
    workbook = openpyxl.load_workbook(io.BytesIO(content), read_only=True)
    return workbook.worksheets[0].title


def read_structure(content: bytes) -> list[dict[str, Any]]:
    """One record per fuel from the first sheet of a price structure file."""
    workbook = openpyxl.load_workbook(io.BytesIO(content), data_only=True, read_only=True)
    rows = list(workbook.worksheets[0].iter_rows(values_only=True))
    header_at = next(
        (i for i, row in enumerate(rows) if UNIT_LABEL in (label(cell) for cell in row)), None
    )
    if header_at is None:
        raise SchemaChangedError(f"{SOURCE}: no {UNIT_LABEL} header row")
    columns = header_columns(rows[header_at])
    records, footnoted = [], set()
    for row in rows[header_at + 1 :]:
        cells = list(row) + [None] * (max(columns.values()) + 1 - len(row))
        fuel = cells[columns["fuel"]]
        if not isinstance(fuel, str) or number_or_none(cells[columns["oil_fund_thb"]]) is None:
            continue  # unit lines, averages and notes
        fuel = fuel.strip()
        if fuel not in FUELS:
            raise SchemaChangedError(f"{SOURCE}: unknown fuel {fuel!r}")
        if any(isinstance(cell, str) and cell.strip().endswith("*") for cell in cells):
            # A footnote mark: on 2026-05-14 GASOHOL91 showed "2.39*" while its other parts
            # added up to the wholesale price with no oil fund at all. Not guessed; skipped.
            footnoted.add(fuel)
            continue
        record = {"fuel": fuel}
        for name, index in columns.items():
            if name != "fuel":
                record[name] = number(cells[index])
        record.setdefault("discount_thb", None)
        check_adds_up(record)
        records.append(record)
    missing = FUELS - footnoted - {record["fuel"] for record in records}
    if missing:
        raise SchemaChangedError(f"{SOURCE}: fuels missing: {sorted(missing)}")
    return records


def number_or_none(value: Any) -> float | None:
    try:
        return number(value)
    except SchemaChangedError:
        return None


def check_adds_up(record: dict[str, Any]) -> None:
    parts = [
        "ex_refinery_thb",
        "discount_thb",
        "excise_tax_thb",
        "municipal_tax_thb",
        "oil_fund_thb",
        "conservation_fund_thb",
    ]
    total = sum(record[name] or 0.0 for name in parts)
    if record["wholesale_thb"] is None or abs(total - record["wholesale_thb"]) > TOLERANCE:
        raise SchemaChangedError(
            f"{SOURCE}: {record['fuel']} parts add up to {total:.4f}, "
            f"not the wholesale price {record['wholesale_thb']}"
        )


def to_bronze(payload: dict[str, Any], fetched_at_utc: datetime) -> list[dict[str, Any]]:
    records: dict[tuple[date, str], dict[str, Any]] = {}
    for file in sorted(payload["files"], key=lambda f: f.get("created") or ""):
        announced = announced_on(file["name"])
        day = effective_date(sheet_name(file["content"]), announced)
        for record in read_structure(file["content"]):
            records[(day, record["fuel"])] = {
                "effective_date": day,
                "announced_on": announced,
                **record,
                "file_name": file["name"],
                "source_file": file["url"],
                "file_added_at": file.get("created"),
                "fetched_at_utc": fetched_at_utc,
            }
    if not records:
        raise SchemaChangedError(f"{SOURCE}: no files")
    return [records[key] for key in sorted(records)]


def latest_date(payload: dict[str, Any]) -> date:
    return max(announced_on(file["name"]) for file in payload["files"])


def offo_price_structure(payload: dict[str, Any], fetched_at_utc: datetime):
    records = to_bronze(payload, fetched_at_utc)

    @dlt.resource(
        name=TABLE,
        primary_key=("effective_date", "fuel"),
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=COLUMNS,
    )
    def resource():
        yield records

    return resource()


def load(
    payload: dict[str, Any],
    warehouse: str,
    fetched_at_utc: datetime | None = None,
    pipelines_dir: Path | None = None,
) -> Any:
    pipeline = bronze_pipeline(SOURCE, warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(offo_price_structure(payload, stamp))


def main() -> None:
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--all", action="store_true", help="read every file, not only new ones")
    args = parser.parse_args()
    load_dotenv(".env")
    warehouse = warehouse_url()
    payload = fetch_raw(None if args.all else latest_file_added(warehouse))
    if not payload["files"]:
        print(f"{payload['dataset']}: no new files")
        return
    print(f"{payload['dataset']}: {len(payload['files'])} files up to {latest_date(payload)}")
    print(load(payload, warehouse))


if __name__ == "__main__":
    main()
