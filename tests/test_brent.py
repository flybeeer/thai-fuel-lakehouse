"""Brent source: contract on the recorded Yahoo sample, transform, and idempotent bronze load."""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import brent
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir

FIXTURE = Path(__file__).parent / "fixtures" / "brent.json"
FETCHED_AT = datetime(2026, 12, 13, 4, 16, tzinfo=UTC)


@pytest.fixture
def records():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]


def test_fixture_matches_contract(records):
    assert records, "fixture is empty"
    brent.validate(records)


def test_renamed_field_fails_loudly(records):
    changed = copy.deepcopy(records)
    changed[0]["Adj Close"] = changed[0].pop("Close")
    with pytest.raises(SchemaChangedError, match=r"missing=\['Close'\] extra=\['Adj Close'\]"):
        brent.validate(changed)


def test_null_price_fails_loudly(records):
    changed = copy.deepcopy(records)
    changed[-1]["Close"] = None
    with pytest.raises(SchemaChangedError, match="null"):
        brent.validate(changed)


def test_trade_date_keeps_exchange_day():
    # Midnight New York is 05:00 UTC the same day, but a +09:00 stamp would be the day before
    # in UTC; the trading day must come from the local date either way.
    assert brent.trade_date("2026-11-12 00:00:00-05:00") == date(2026, 11, 12)
    assert brent.trade_date("2026-11-12 00:00:00+09:00") == date(2026, 11, 12)


def test_to_bronze_rounds_float32_noise():
    raw = {
        "Date": "2026-11-12 00:00:00-05:00",
        "Open": 92.51000213623047,
        "High": 96.25,
        "Low": 91.19000244140625,
        "Close": 95.81999969482422,
        "Volume": 35151,
    }
    [row] = brent.to_bronze([raw], FETCHED_AT)
    assert row == {
        "symbol": "BZ=F",
        "trade_date": date(2026, 11, 12),
        "open_usd": 92.51,
        "high_usd": 96.25,
        "low_usd": 91.19,
        "close_usd": 95.82,
        "volume": 35151,
        "fetched_at_utc": FETCHED_AT,
    }


def test_load_twice_upserts_latest_bar(records, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    brent.load(records, warehouse, FETCHED_AT, pipelines)

    # The second run sees the same days, with the last bar revised as a live session would.
    revised = copy.deepcopy(records)
    revised[-1]["Close"] = 99.99
    brent.load(revised, warehouse, FETCHED_AT, pipelines)

    rows = read_table_dir(table_dir(warehouse, brent.TABLE), order_by="trade_date")
    assert len(rows) == len({record["Date"][:10] for record in records})
    assert rows[-1]["close_usd"] == 99.99
    assert rows[0]["close_usd"] == round(records[0]["Close"], 2)
