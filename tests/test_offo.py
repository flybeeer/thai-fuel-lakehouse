"""OFFO price structure files (ADR-020): parsing, contract and load, on three recorded files.

The files are real (Open Data Common): 14 May 2026 has a footnoted oil fund value, 15 June has
no DISCOUNT column, 27 November has one.
"""

import io
import json
from datetime import UTC, date, datetime
from pathlib import Path

import openpyxl
import pytest

from ingestion import offo
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir

FIXTURES = Path(__file__).parent / "fixtures"
FETCHED_AT = datetime(2026, 12, 20, 15, tzinfo=UTC)


def fixture_payload() -> dict:
    """The recorded payload, with each file's bytes read from tests/fixtures/offo/."""
    recorded = json.loads((FIXTURES / "offo.json").read_text(encoding="utf-8"))["payload"]
    files = [
        {
            **{k: v for k, v in file.items() if k != "fixture"},
            "content": (FIXTURES / file["fixture"]).read_bytes(),
        }
        for file in recorded["files"]
    ]
    return {**recorded, "files": files}


def content(index: int) -> bytes:
    return fixture_payload()["files"][index]["content"]


def by_fuel(records):
    return {record["fuel"]: record for record in records}


def test_columns_are_found_with_and_without_a_discount_column():
    june = by_fuel(offo.read_structure(content(1)))
    november = by_fuel(offo.read_structure(content(2)))

    assert june["H-DIESEL B7"]["discount_thb"] is None
    assert june["H-DIESEL B7"]["oil_fund_thb"] == 0.2
    assert november["H-DIESEL B7"]["discount_thb"] == -2.0
    assert november["H-DIESEL B7"]["oil_fund_thb"] == -0.92
    assert november["H-DIESEL B7"]["excise_tax_thb"] == 6.92
    assert november["GASOHOL95 E10"]["oil_fund_thb"] == 3.43
    assert november["GASOHOL95 E10"]["retail_thb"] == 37.44


def test_a_footnoted_row_is_skipped_and_the_rest_kept():
    may = by_fuel(offo.read_structure(content(0)))
    assert "GASOHOL91" not in may
    assert may["GASOHOL95 E10"]["oil_fund_thb"] == 2.39


def test_effective_date_is_the_sheet_date_after_the_announcement():
    payload = fixture_payload()
    rows = offo.to_bronze(payload, FETCHED_AT)
    days = sorted({(row["announced_on"], row["effective_date"]) for row in rows})
    assert days == [
        (date(2026, 5, 14), date(2026, 5, 15)),
        (date(2026, 6, 15), date(2026, 6, 16)),
        (date(2026, 11, 27), date(2026, 11, 26)),
    ]


@pytest.mark.parametrize(
    ("sheet", "announced", "expected"),
    [
        ("อัตราเงินกองทุนฯ ณ 16 มิ.ย.69", date(2026, 6, 15), date(2026, 6, 16)),
        ("อัตราเงินกองทุนฯ ณ 21 มิ.ย.", date(2026, 6, 19), date(2026, 6, 21)),
        ("อัตราเงินกองทุนฯ ณ 2 ม.ค.", date(2026, 12, 31), date(2027, 1, 2)),
        ("หลังปรับ", date(2026, 4, 8), date(2026, 4, 8)),
    ],
)
def test_effective_date_from_the_sheet_name(sheet, announced, expected):
    assert offo.effective_date(sheet, announced) == expected


def test_a_sheet_date_far_from_the_announcement_fails():
    with pytest.raises(SchemaChangedError):
        offo.effective_date("อัตราเงินกองทุนฯ ณ 16 ก.ย.69", date(2026, 6, 15))


def test_announcement_day_comes_from_the_thai_file_name():
    name = "โครงสร้างราคาน้ำมัน หลัง กบน. ปรับอัตรากองทุนน้ำมันฯ วันจันทร์, 15 มิถุนายน 2569"
    assert offo.announced_on(name) == date(2026, 6, 15)
    with pytest.raises(SchemaChangedError):
        offo.announced_on("price structure")


def edited(index: int, change) -> bytes:
    # Values, not formulas: openpyxl saves no computed values, so formulas would read as empty.
    workbook = openpyxl.load_workbook(io.BytesIO(content(index)), data_only=True)
    change(workbook.worksheets[0])
    out = io.BytesIO()
    workbook.save(out)
    return out.getvalue()


def find(sheet, text):
    return next(cell for row in sheet.iter_rows() for cell in row if cell.value == text)


def test_a_row_that_does_not_add_up_fails():
    def wrong_fund(sheet):
        fuel = find(sheet, "GASOHOL95 E10")
        oil = find(sheet, "OIL")
        sheet.cell(row=fuel.row, column=oil.column).value = 9.99

    assert offo.read_structure(edited(2, lambda sheet: None))  # the copy alone still parses
    with pytest.raises(
        SchemaChangedError, match="add up to 38.2027, not the wholesale price 31.6427"
    ):
        offo.read_structure(edited(2, wrong_fund))


def test_an_unknown_fuel_fails():
    with pytest.raises(SchemaChangedError, match="unknown fuel"):
        offo.read_structure(
            edited(2, lambda sheet: setattr(find(sheet, "GASOHOL91"), "value", "GASOHOL91 E20"))
        )


def test_a_renamed_column_fails():
    with pytest.raises(SchemaChangedError, match="header"):
        offo.read_structure(edited(2, lambda sheet: setattr(find(sheet, "OIL"), "value", "LEVY")))


def test_load_twice_keeps_one_row_per_date_and_fuel(tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    payload = fixture_payload()
    offo.load(payload, warehouse, FETCHED_AT, pipelines)
    offo.load(payload, warehouse, FETCHED_AT, pipelines)

    rows = read_table_dir(table_dir(warehouse, offo.TABLE), "effective_date")
    keys = [(row["effective_date"], row["fuel"]) for row in rows]
    assert len(keys) == len(set(keys)) == 7 + 8 + 8
    assert {row["source_file"][:23] for row in rows} == {"https://www.offo.or.th/"}


def fake_catalog(monkeypatch, files):
    """Serve ``files`` as the catalog's listing; returns the addresses downloaded."""
    listing = [{key: file[key] for key in ("name", "url", "created")} for file in files]
    monkeypatch.setattr(
        offo, "list_files", lambda: {"dataset": "d", "license": "l", "files": listing}
    )
    downloaded = []

    class Response:
        def __init__(self, url):
            self.content = next(f["content"] for f in files if f["url"] == url)

        def raise_for_status(self):
            pass

    def get(url, **kwargs):
        downloaded.append(url)
        return Response(url)

    monkeypatch.setattr(offo.httpx, "get", get)
    monkeypatch.setattr(offo, "PAUSE_SECONDS", 0)
    return downloaded


def test_latest_file_added_is_none_before_the_first_load_then_the_newest(tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    assert offo.latest_file_added(warehouse) is None
    payload = fixture_payload()
    offo.load(payload, warehouse, FETCHED_AT, tmp_path / "dlt")
    assert offo.latest_file_added(warehouse) == max(f["created"] for f in payload["files"])


def test_only_files_added_after_the_newest_in_bronze_are_downloaded(monkeypatch):
    files = fixture_payload()["files"]
    downloaded = fake_catalog(monkeypatch, files)

    fetched = offo.fetch_raw(files[1]["created"])

    assert downloaded == [files[2]["url"]]
    assert [file["url"] for file in fetched["files"]] == downloaded
    assert offo.fetch_raw(files[2]["created"])["files"] == []
    assert len(offo.fetch_raw(None)["files"]) == 3


def test_a_correction_sharing_a_date_is_not_overwritten_by_the_next_run(tmp_path, monkeypatch):
    # Two files in force on the same day, as on 2026-11-26: the later one must stay in bronze.
    november = fixture_payload()["files"][2]
    earlier = {**november, "url": november["url"] + "?first", "created": "2026-11-27T03:50:40"}
    files = [earlier, november]
    warehouse = (tmp_path / "warehouse").as_uri()
    offo.load({"license": "l", "files": files}, warehouse, FETCHED_AT, tmp_path / "dlt")

    downloaded = fake_catalog(monkeypatch, files)
    assert offo.fetch_raw(offo.latest_file_added(warehouse))["files"] == []
    assert downloaded == []
    rows = read_table_dir(table_dir(warehouse, offo.TABLE))
    sources = {row["source_file"] for row in rows}
    assert sources == {november["url"]}
