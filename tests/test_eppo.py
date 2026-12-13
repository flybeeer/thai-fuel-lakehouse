"""EPPO Bangkok retail prices: layout contract on a cut of the real workbook, parsing, load."""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import eppo
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir

FIXTURE = Path(__file__).parent / "fixtures" / "eppo_p09_sample.json"
WORKBOOK = Path(__file__).parent.parent / "data" / "eppo" / "P09.xls"
FETCHED_AT = datetime(2026, 12, 13, 7, 0, tzinfo=UTC)


@pytest.fixture
def rows():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]


def records(rows):
    return eppo.to_bronze(rows, "P09.xls", FETCHED_AT)


def find(rows, text):
    return next(i for i, row in enumerate(rows) if eppo.label(row).startswith(text))


def test_fixture_matches_layout_contract(rows):
    eppo.validate_layout(rows)


def test_inserted_column_fails_loudly(rows):
    shifted = [[row[0], None, *row[1:]] for row in rows]
    with pytest.raises(SchemaChangedError, match="header"):
        eppo.validate_layout(shifted)


def test_other_table_fails_loudly(rows):
    changed = copy.deepcopy(rows)
    changed[1][0] = "WHOLESALE PRICE OF PETROLEUM PRODUCTS"
    with pytest.raises(SchemaChangedError, match="title"):
        eppo.validate_layout(changed)


def test_broken_month_block_fails_loudly(rows):
    changed = copy.deepcopy(rows)
    changed[find(changed, "-JAN") + 1][0] = "(AVG)"
    with pytest.raises(SchemaChangedError, match="WT.AVG"):
        eppo.month_blocks(changed)


def test_text_in_price_cell_fails_loudly(rows):
    changed = copy.deepcopy(rows)
    changed[find(changed, "-JAN")][1] = "n/a"
    with pytest.raises(SchemaChangedError, match="non-numeric"):
        records(changed)


def test_months_parse_including_lowercase_label(rows):
    months = sorted({record["price_month"] for record in records(rows)})
    assert months == [
        date(2003, 1, 1),
        date(2003, 2, 1),
        date(2018, 1, 1),
        date(2020, 9, 1),
        date(2020, 10, 1),
        date(2023, 12, 1),
        date(2026, 11, 1),
    ]


def test_year_summaries_with_div0_are_skipped(rows):
    # The fixture keeps 2018's summary block, whose #DIV/0! cells are null; summaries never
    # become records, so 2018 contributes only its January month block.
    assert {r["price_month"] for r in records(rows) if r["price_month"].year == 2018} == {
        date(2018, 1, 1)
    }


def test_products_not_sold_yet_are_absent(rows):
    january_2003 = {
        r["product_code"] for r in records(rows) if r["price_month"] == date(2003, 1, 1)
    }
    assert "gasoline_95" in january_2003
    assert "gasohol_e85" not in january_2003  # E85 starts in 2009


def test_record_values_come_from_min_wavg_max_rows(rows):
    start = find(rows, "-NOV")
    expected = [round(rows[start + offset][3], 4) for offset in range(3)]
    [record] = [
        r
        for r in records(rows)
        if r["price_month"] == date(2026, 11, 1) and r["product_code"] == "gasohol_95_e10"
    ]
    assert [record["min_thb"], record["wavg_thb"], record["max_thb"]] == expected
    assert record["product_header"] == "GASOHOL 95 (E10)"


def test_load_twice_is_idempotent(rows, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    eppo.load(rows, "P09.xls", warehouse, FETCHED_AT, pipelines)
    eppo.load(rows, "P09.xls", warehouse, FETCHED_AT, pipelines)
    loaded = read_table_dir(table_dir(warehouse, eppo.TABLE))
    assert len(loaded) == len(records(rows))


@pytest.mark.skipif(not WORKBOOK.exists(), reason="workbook is downloaded by hand, not in git")
def test_full_workbook_parses():
    parsed = eppo.to_bronze(eppo.read_sheet(WORKBOOK), WORKBOOK.name, FETCHED_AT)
    months = {record["price_month"] for record in parsed}
    assert min(months) == date(2003, 1, 1)
    assert len(months) >= 287
