"""Bangchak source: contract on the recorded (URL-redacted) response, transform, idempotent load.

The raw fixture is git-ignored because its asset URLs can reveal the unofficial endpoint;
bangchak_redacted.json is the same response with every URL replaced, so these tests run in CI.
"""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import bangchak
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir
from scripts.spike_sources import REDACTED_URL, redact_urls

FIXTURE = Path(__file__).parent / "fixtures" / "bangchak_redacted.json"
FETCHED_AT = datetime(2026, 12, 13, 6, 0, tzinfo=UTC)


@pytest.fixture
def payload():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]


def products(payload):
    return json.loads(payload[0]["OilList"])


def with_products(payload, items):
    changed = copy.deepcopy(payload)
    changed[0]["OilList"] = json.dumps(items)
    return changed


def test_fixture_matches_contract(payload):
    bangchak.validate(payload)


def test_fixture_has_no_urls():
    assert "://" not in FIXTURE.read_text(encoding="utf-8")


def test_redact_urls_reaches_json_inside_strings():
    doc = {"OilList": '[{"Icon":"https://host.example/a.png"}]', "n": 1}
    assert redact_urls(doc) == {"OilList": f'[{{"Icon":"{REDACTED_URL}"}}]', "n": 1}


def test_renamed_price_field_fails_loudly(payload):
    items = products(payload)
    items[0]["Price"] = items[0].pop("PriceToday")
    with pytest.raises(SchemaChangedError, match="PriceToday"):
        bangchak.validate(with_products(payload, items))


def test_oil_list_no_longer_a_string_fails_loudly(payload):
    payload[0]["OilList"] = products(payload)
    with pytest.raises(SchemaChangedError, match="OilList"):
        bangchak.validate(payload)


def test_duplicate_product_fails_loudly(payload):
    items = products(payload)
    with pytest.raises(SchemaChangedError, match="duplicate"):
        bangchak.validate(with_products(payload, [*items, items[0]]))


def test_icon_changes_are_ignored(payload):
    items = [{**item, "IconWeb6": "x"} for item in products(payload)]
    for item in items:
        item.pop("Icon", None)
    bangchak.validate(with_products(payload, items))


def test_thai_date_rejects_buddhist_era():
    assert bangchak.thai_date("11/12/2026") == date(2026, 12, 11)
    with pytest.raises(SchemaChangedError, match="Buddhist"):
        bangchak.thai_date("11/12/2569")


def test_announced_at_converts_bangkok_to_utc():
    header = {"OilPriceDate": "11/12/2026", "OilPriceTime": "20:30"}
    assert bangchak.announced_at_utc(header) == datetime(2026, 12, 11, 13, 30, tzinfo=UTC)


def test_to_bronze_keeps_prices_as_served(payload):
    rows = bangchak.to_bronze(payload, FETCHED_AT)
    first = products(payload)[0]
    assert len(rows) == len(products(payload))
    assert rows[0]["snapshot_date"] == bangchak.thai_date(payload[0]["OilDateNow"])
    assert rows[0]["product_name"] == first["OilName"].strip()
    assert rows[0]["price_yesterday_thb"] == first["PriceYesterday"]
    assert rows[0]["price_today_thb"] == first["PriceToday"]
    assert "PriceDifYesterday" not in rows[0]


def test_load_twice_upserts_snapshot(payload, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    bangchak.load(payload, warehouse, FETCHED_AT, pipelines)

    items = products(payload)
    items[0]["PriceToday"] = 99.99
    bangchak.load(with_products(payload, items), warehouse, FETCHED_AT, pipelines)

    rows = read_table_dir(table_dir(warehouse, bangchak.TABLE))
    assert len(rows) == len(items)
    by_name = {row["product_name"]: row for row in rows}
    assert by_name[items[0]["OilName"].strip()]["price_today_thb"] == 99.99
