"""Brent source: contract on the recorded EIA sample, staleness, and idempotent bronze load."""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
import xlrd

from ingestion import brent
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir

FIXTURE = Path(__file__).parent / "fixtures" / "brent.json"
FETCHED_AT = datetime(2026, 12, 17, 5, 0, tzinfo=UTC)


@pytest.fixture
def payload():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]


class Sheet:
    """The few xlrd calls the parser makes, on plain (type, value) cells."""

    def __init__(self, rows):
        self.rows = rows
        self.nrows = len(rows)
        self.ncols = max(len(row) for row in rows)

    def cell_type(self, row, column):
        return self.rows[row][column][0]

    def cell_value(self, row, column):
        return self.rows[row][column][1]


def text(*values):
    return [(xlrd.XL_CELL_TEXT, value) for value in values]


def day(serial, price):
    return [(xlrd.XL_CELL_DATE, serial), price]


@pytest.fixture
def sheets(monkeypatch):
    sheets = {
        "Contents": Sheet(
            [text("", "Workbook Contents", ""), text("", "Release Date:", "12/16/2026")]
        ),
        "Data 1": Sheet(
            [
                text("Back to Contents", "Data 1"),
                text("Sourcekey", "RBRTE"),
                text("Date", brent.TITLE),
                day(46370.0, (xlrd.XL_CELL_NUMBER, 84.28)),
                day(46371.0, (xlrd.XL_CELL_EMPTY, "")),
            ]
        ),
    }
    book = SimpleNamespace(
        datemode=0, sheet_names=lambda: list(sheets), sheet_by_name=lambda name: sheets[name]
    )
    monkeypatch.setattr(xlrd, "open_workbook", lambda file_contents: book)
    return sheets


def test_read_workbook(sheets):
    assert brent.read_workbook(b"") == {
        "released_on": "2026-12-16",
        "series": "RBRTE",
        "title": brent.TITLE,
        "prices": [["2026-12-14", 84.28], ["2026-12-15", None]],
    }


def test_missing_sheet_fails_loudly(sheets):
    del sheets["Data 1"]
    with pytest.raises(SchemaChangedError, match="Data 1"):
        brent.read_workbook(b"")


def test_fixture_matches_contract(payload):
    brent.validate(payload)
    assert brent.latest_price_date(payload) == date(2026, 12, 15)


@pytest.mark.parametrize(
    "change",
    [
        {"series": "RWTC"},
        {"title": "Europe Brent Spot Price FOB (Euros per Barrel)"},
        {"prices": []},
        {"prices": [["2026-12-14", None]]},
        {"prices": [[None, 84.28]]},
        {"prices": [["2026-12-14", 84.28], ["2026-12-14", 84.28]]},
    ],
)
def test_changed_workbook_fails_loudly(payload, change):
    with pytest.raises(SchemaChangedError):
        brent.validate({**payload, **change})


def test_weekly_gap_is_normal_but_a_frozen_workbook_is_not(payload):
    brent.check_recent(payload, date(2026, 12, 30))
    with pytest.raises(brent.StaleSourceError, match="2026-12-15"):
        brent.check_recent(payload, date(2027, 1, 6))


def test_since_limits_the_rows(payload):
    rows = brent.to_bronze(payload, FETCHED_AT, since=date(2026, 12, 15))
    assert rows == [
        {
            "series": "RBRTE",
            "price_date": date(2026, 12, 15),
            "price_usd": 83.33,
            "released_on": date(2026, 12, 16),
            "fetched_at_utc": FETCHED_AT,
        }
    ]


def test_load_twice_upserts_revised_price(payload, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    brent.load(payload, warehouse, FETCHED_AT, pipelines)

    # The daily run only sends recent days; EIA has revised the last one.
    revised = copy.deepcopy(payload)
    revised["prices"][-1][1] = 99.99
    brent.load(revised, warehouse, FETCHED_AT, pipelines, since=date(2026, 12, 1))

    rows = read_table_dir(table_dir(warehouse, brent.TABLE), order_by="price_date")
    assert len(rows) == len(payload["prices"])
    assert rows[-1]["price_usd"] == 99.99
    assert rows[0]["price_usd"] == payload["prices"][0][1]
