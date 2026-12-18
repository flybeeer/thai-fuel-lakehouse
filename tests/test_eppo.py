"""EPPO Bangkok retail prices: contract on a cut of the real CSV, parsing, load."""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import eppo
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir

FIXTURE = Path(__file__).parent / "fixtures" / "eppo.json"
FETCHED_AT = datetime(2026, 12, 13, 7, 0, tzinfo=UTC)


@pytest.fixture
def payload():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]


def records(payload):
    return eppo.to_bronze(payload, FETCHED_AT)


def edited(payload, old, new):
    changed = copy.deepcopy(payload)
    assert old in changed["csv"]
    changed["csv"] = changed["csv"].replace(old, new, 1)
    return changed


def test_fixture_matches_contract(payload):
    eppo.validate(eppo.read_rows(payload["csv"]))


def test_changed_columns_fail_loudly(payload):
    with pytest.raises(SchemaChangedError, match="columns"):
        records(edited(payload, "Price,Value", "Statistic,Value"))


def test_unknown_product_fails_loudly(payload):
    with pytest.raises(SchemaChangedError, match="unknown product"):
        records(edited(payload, ",E10,", ",GASOHOL 95 E10,"))


def test_changed_unit_fails_loudly(payload):
    lpg = "LPG COOKING (B/KG),MIN,"
    start = payload["csv"].index(lpg)
    line = payload["csv"][start : payload["csv"].index("\n", start)]
    with pytest.raises(SchemaChangedError, match="LPG COOKING .* 'Baht/Litre'"):
        records(edited(payload, line, line.replace("Baht/Kilogram", "Baht/Litre")))


def test_text_in_price_fails_loudly(payload):
    with pytest.raises(SchemaChangedError, match="non-numeric"):
        records(edited(payload, "2003,January,ULG 95,MIN,16.8", "2003,January,ULG 95,MIN,n/a"))


def test_duplicated_row_fails_loudly(payload):
    row = "2003,January,ULG 95,MIN,16.8,Baht/Litre\n"
    with pytest.raises(SchemaChangedError, match="two MIN"):
        records(edited(payload, row, row + row))


def test_months_parse(payload):
    months = sorted({record["price_month"] for record in records(payload)})
    assert months == [
        date(2003, 1, 1),
        date(2003, 2, 1),
        date(2018, 1, 1),
        date(2020, 9, 1),
        date(2020, 10, 1),
        date(2023, 12, 1),
        date(2026, 9, 1),
    ]
    assert eppo.latest_month(payload) == date(2026, 9, 1)


def test_products_not_sold_yet_are_absent(payload):
    january_2003 = {
        r["product_code"] for r in records(payload) if r["price_month"] == date(2003, 1, 1)
    }
    assert "gasoline_95" in january_2003
    assert "gasohol_e85" not in january_2003  # E85 starts in 2009


def test_autogas_per_litre_is_skipped(payload):
    assert "LPG AUTOMOBILE (B/L)" in payload["csv"]
    headers = {record["product_header"] for record in records(payload)}
    assert "LPG AUTOMOBILE (B/L)" not in headers
    assert "LPG AUTOMOBILE (B/KG)" in headers


def test_record_values_come_from_min_wavg_max_rows(payload):
    [record] = [
        r
        for r in records(payload)
        if r["price_month"] == date(2026, 9, 1) and r["product_code"] == "gasohol_95_e10"
    ]
    # Matches EPPO's P09.xls for the same month (checked on 2026-12-17).
    assert record["wavg_thb"] == 39.33
    assert record["min_thb"] <= record["wavg_thb"] <= record["max_thb"]
    assert record["product_header"] == "E10"
    assert record["source_file"] == payload["resource_url"]


def test_diesel_premium_average_lies_within_its_range(payload):
    # P09.xls put this average below the month's minimum in 2026; the CSV does not.
    [record] = [
        r
        for r in records(payload)
        if r["price_month"] == date(2026, 9, 1) and r["product_code"] == "diesel_premium"
    ]
    assert record["min_thb"] <= record["wavg_thb"] <= record["max_thb"]


def test_load_twice_is_idempotent(payload, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    eppo.load(payload, warehouse, FETCHED_AT, pipelines)
    eppo.load(payload, warehouse, FETCHED_AT, pipelines)
    loaded = read_table_dir(table_dir(warehouse, eppo.TABLE))
    assert len(loaded) == len(records(payload))


def workbook_month(payload):
    """The latest month again, as October 2026 from P09.xls: how bronze looked before ADR-016."""
    old = copy.deepcopy(payload)
    lines = old["csv"].splitlines()
    latest = [line for line in lines[1:] if line.startswith("2026,September,")]
    old["csv"] = "\n".join(
        [lines[0], *(line.replace(",September,", ",October,") for line in latest)]
    )
    old["resource_url"] = "P09.xls"
    return old


def test_rows_not_from_catalog_are_listed_then_deleted(payload, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    eppo.load(payload, warehouse, FETCHED_AT, pipelines)
    eppo.load(workbook_month(payload), warehouse, FETCHED_AT, pipelines)
    before = read_table_dir(table_dir(warehouse, eppo.TABLE))
    workbook = [row for row in before if row["source_file"] == "P09.xls"]
    assert workbook and {row["price_month"] for row in workbook} == {date(2026, 10, 1)}

    listed = eppo.rows_not_from_catalog(warehouse, pipelines)
    assert len(listed) == len(workbook)
    assert len(read_table_dir(table_dir(warehouse, eppo.TABLE))) == len(before)

    deleted = eppo.rows_not_from_catalog(warehouse, pipelines, apply=True)
    after = read_table_dir(table_dir(warehouse, eppo.TABLE))
    assert len(deleted) == len(workbook)
    assert len(after) == len(before) - len(workbook)
    assert all(row["source_file"] == payload["resource_url"] for row in after)
    assert eppo.rows_not_from_catalog(warehouse, pipelines, apply=True) == []

    # The daily load still writes to the table after the delete.
    eppo.load(payload, warehouse, FETCHED_AT, pipelines)
    assert len(read_table_dir(table_dir(warehouse, eppo.TABLE))) == len(after)
