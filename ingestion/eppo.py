"""EPPO monthly retail fuel prices in Bangkok (2003-present) into bronze.eppo_retail_price_monthly.

Source: EPPO's open dataset "ราคาขายปลีกน้ำมันสำเร็จรูป" (dataset_11_58), listed on data.go.th
under the DGA Open Government License and served from EPPO's own CKAN catalog (ADR-016). The
catalog's API gives the current file's address; data.go.th itself refuses GitHub's runners. The
file is replaced about once a month and runs two to three months behind.

Layout: one row per month, product and statistic: Year, Month, Product, Price (MIN, WT.AVG or
MAX), Value, UNIT. One row per (month, product) is written; every run upserts the whole history,
so EPPO's corrections reach bronze too.

    uv run python -m ingestion.eppo
"""

from __future__ import annotations

import argparse
import csv
import io
from collections.abc import Iterable
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt
import httpx

from ingestion.contracts import SchemaChangedError
from ingestion.lake import bronze_pipeline, warehouse_url

SOURCE = "eppo"
TABLE = "eppo_retail_price_monthly"
CATALOG = "https://catalog.eppo.go.th/"
CATALOG_API = f"{CATALOG}api/3/action/package_show"
DATASET = "dataset_11_58"
TIMEOUT = httpx.Timeout(60.0)

HEADER = ["Year", "Month", "Product", "Price", "Value", "UNIT"]
STATISTICS = {"MIN": "min_thb", "WT.AVG": "wavg_thb", "MAX": "max_thb"}
MONTHS = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)
LITRE = "Baht/Litre"
KILOGRAM = "Baht/Kilogram"

# EPPO's product name -> (product code, unit). Names and units are part of the contract: a new or
# renamed product stops the load instead of being dropped or mislabelled. Diesel naming changed on
# 2020-10-01: "HSD" became "HSD B7" and the former "HSD B10" became plain "HSD"; EPPO's file
# already carries the new names for the whole history, and codes follow the blend.
PRODUCTS: dict[str, tuple[str, str]] = {
    "ULG 95": ("gasoline_95", LITRE),
    "UGR 91": ("gasoline_91", LITRE),
    "E10": ("gasohol_95_e10", LITRE),
    "E20": ("gasohol_e20", LITRE),
    "E85": ("gasohol_e85", LITRE),
    "GASOHOL 91": ("gasohol_91_e10", LITRE),
    "KEROSENE": ("kerosene", LITRE),
    "HSD B7": ("diesel_b7", LITRE),
    "HSD": ("diesel_b10", LITRE),
    "HSD B20": ("diesel_b20", LITRE),
    "HSD PREMIUM": ("diesel_premium", LITRE),
    "B5": ("diesel_b5", LITRE),
    "LSD": ("diesel_lsd", LITRE),
    "FUEL OIL 600 (2%S)": ("fuel_oil_600_2s", LITRE),
    "FUEL OIL 1500 (2%S)": ("fuel_oil_1500_2s", LITRE),
    "LPG LOW INCOME HOUSEHOLD (B/KG)": ("lpg_low_income_household", KILOGRAM),
    "LPG COOKING (B/KG)": ("lpg_cooking", KILOGRAM),
    "LPG INDUSTRY (B/KG)": ("lpg_industry", KILOGRAM),
    "LPG AUTOMOBILE (B/KG)": ("lpg_auto", KILOGRAM),
}
# Autogas per litre repeats lpg_auto in another unit; one unit per product keeps silver simple.
SKIPPED = {"LPG AUTOMOBILE (B/L)": LITRE}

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


def fetch_raw() -> dict[str, Any]:
    """The catalog's description of the dataset, then its CSV file, as one payload."""
    response = httpx.get(CATALOG_API, params={"id": DATASET}, timeout=TIMEOUT)
    response.raise_for_status()
    package = response.json()["result"]
    [resource] = [r for r in package["resources"] if r.get("format", "").upper() == "CSV"]
    download = httpx.get(resource["url"], timeout=TIMEOUT, follow_redirects=True)
    download.raise_for_status()
    return {
        "dataset": package["name"],
        "license": package.get("license_title"),
        "resource_url": resource["url"],
        "last_modified": resource.get("last_modified"),
        # utf-8-sig drops the byte-order mark the file starts with.
        "csv": download.content.decode("utf-8-sig"),
    }


def is_outage(error: Exception) -> bool:
    """True when the catalog was unreachable or failed on its own side (5xx).

    Such errors pass after a while (522 from Cloudflare on 2026-12-19 and 2026-12-20). A 4xx
    means the dataset moved or access changed, which needs a person, so it is not an outage.
    """
    if isinstance(error, httpx.TransportError):
        return True
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.is_server_error
    return False


def read_rows(text: str) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(text))
    if reader.fieldnames != HEADER:
        raise SchemaChangedError(f"{SOURCE}: columns are {reader.fieldnames}, expected {HEADER}")
    return list(reader)


def month_of(row: dict[str, str]) -> date:
    if row["Month"] not in MONTHS or not row["Year"].isdigit():
        raise SchemaChangedError(f"{SOURCE}: month {row['Year']!r} {row['Month']!r}")
    return date(int(row["Year"]), MONTHS.index(row["Month"]) + 1, 1)


def price(value: str) -> float | None:
    text = value.strip()
    if text in ("", "-"):
        return None
    try:
        number = float(text)
    except ValueError as error:
        raise SchemaChangedError(f"{SOURCE}: non-numeric price {value!r}") from error
    # Monthly averages carry spreadsheet noise (49.224238...); 4 decimals are exact enough.
    return round(number, 4)


def validate(rows: Iterable[dict[str, str]]) -> None:
    for row in rows:
        product, statistic = row["Product"], row["Price"]
        expected = PRODUCTS.get(product, (None, SKIPPED.get(product)))[1]
        if expected is None:
            raise SchemaChangedError(f"{SOURCE}: unknown product {product!r}")
        if row["UNIT"] != expected:
            raise SchemaChangedError(f"{SOURCE}: {product} is in {row['UNIT']!r}, not {expected}")
        if statistic not in STATISTICS:
            raise SchemaChangedError(f"{SOURCE}: unknown statistic {statistic!r}")


def to_bronze(payload: dict[str, Any], fetched_at_utc: datetime) -> list[dict[str, Any]]:
    rows = read_rows(payload["csv"])
    validate(rows)
    records: dict[tuple[date, str], dict[str, Any]] = {}
    for row in rows:
        if row["Product"] in SKIPPED:
            continue
        code = PRODUCTS[row["Product"]][0]
        key = (month_of(row), code)
        record = records.setdefault(
            key,
            {
                "price_month": key[0],
                "product_code": code,
                "product_header": row["Product"],
                "min_thb": None,
                "wavg_thb": None,
                "max_thb": None,
                "source_file": payload["resource_url"],
                "fetched_at_utc": fetched_at_utc,
            },
        )
        column = STATISTICS[row["Price"]]
        if record[column] is not None:
            raise SchemaChangedError(f"{SOURCE}: {code} {key[0]} has two {row['Price']} rows")
        record[column] = price(row["Value"])
    if not records:
        raise SchemaChangedError(f"{SOURCE}: the file holds no prices")
    # A product with no price in a month was not sold yet; it gets no row.
    return [
        record
        for _, record in sorted(records.items())
        if any(record[column] is not None for column in STATISTICS.values())
    ]


def latest_month(payload: dict[str, Any]) -> date:
    return max(month_of(row) for row in read_rows(payload["csv"]))


def eppo_retail_price_monthly(payload: dict[str, Any], fetched_at_utc: datetime):
    records = to_bronze(payload, fetched_at_utc)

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
    payload: dict[str, Any],
    warehouse: str,
    fetched_at_utc: datetime | None = None,
    pipelines_dir: Path | None = None,
) -> Any:
    pipeline = bronze_pipeline("eppo", warehouse, pipelines_dir)
    stamp = fetched_at_utc or datetime.now(UTC)
    return pipeline.run(eppo_retail_price_monthly(payload, stamp))


def rows_not_from_catalog(
    warehouse: str, pipelines_dir: Path | None = None, apply: bool = False
) -> list[dict[str, Any]]:
    """Rows of bronze not loaded from the open data catalog; with apply, delete them.

    Before ADR-016, bronze was loaded from P09.xls under EPPO's website policy, which forbids
    derived works. Months the catalog's file does not cover yet kept those rows; deleting them
    leaves only data under the open licence the site credits.
    """
    from dlt.common.libs.pyiceberg import get_iceberg_tables
    from pyiceberg.expressions import Not, StartsWith

    pipeline = bronze_pipeline("eppo", warehouse, pipelines_dir)
    pipeline.sync_destination()
    table = get_iceberg_tables(pipeline, TABLE)[TABLE]
    elsewhere = Not(StartsWith("source_file", CATALOG))
    found = table.scan(row_filter=elsewhere).to_arrow().to_pylist()
    if apply and found:
        table.delete(delete_filter=elsewhere)
    return found


def main() -> None:
    from dotenv import load_dotenv

    argparse.ArgumentParser(description=__doc__.splitlines()[0]).parse_args()
    load_dotenv()
    payload = fetch_raw()
    print(f"{payload['dataset']}: up to {latest_month(payload):%Y-%m} ({payload['license']})")
    print(load(payload, warehouse_url()))


if __name__ == "__main__":
    main()
