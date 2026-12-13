"""BOT USD/THB source: contract on the recorded response, transform, and idempotent load."""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import bot_fx
from ingestion.contracts import SchemaChangedError
from ingestion.lake import read_table_dir, table_dir

FIXTURE = Path(__file__).parent / "fixtures" / "bot_fx.json"
FETCHED_AT = datetime(2026, 12, 13, 7, 0, tzinfo=UTC)


@pytest.fixture
def payload():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["payload"]


def detail(payload):
    return payload["result"]["data"]["data_detail"]


def test_fixture_matches_contract(payload):
    assert detail(payload), "fixture has no rates"
    bot_fx.validate(payload)


def test_moved_envelope_fails_loudly(payload):
    payload["result"]["data"]["rows"] = payload["result"]["data"].pop("data_detail")
    with pytest.raises(SchemaChangedError, match="envelope"):
        bot_fx.validate(payload)


def test_renamed_field_fails_loudly(payload):
    detail(payload)[0]["mid_rate"] = detail(payload)[0].pop("rate")
    with pytest.raises(SchemaChangedError, match="missing"):
        bot_fx.validate(payload)


def test_unit_change_fails_loudly(payload):
    header = payload["result"]["data"]["data_header"]
    header["report_uoq_name_eng"] = "(Unit: Baht / 100 Units of Foreign Currency)"
    with pytest.raises(SchemaChangedError, match="unit"):
        bot_fx.validate(payload)


def test_unit_check_ignores_spacing(payload):
    # The published docs show "Unit : Baht / 1 Unit", the live API "Unit: Baht / 1 Unit".
    header = payload["result"]["data"]["data_header"]
    header["report_uoq_name_eng"] = "(Unit : Baht / 1 Unit of Foreign Currency)"
    bot_fx.validate(payload)


def test_to_bronze_parses_string_rate(payload):
    rows = bot_fx.to_bronze(payload, FETCHED_AT)
    first = detail(payload)[0]
    assert rows[0]["rate_date"] == date.fromisoformat(first["period"])
    assert rows[0]["thb_per_usd"] == float(first["rate"])
    assert rows[0]["source_last_updated"] == date.fromisoformat(
        payload["result"]["data"]["data_header"]["last_updated"]
    )


def test_chunks_cover_range_without_overlap():
    parts = list(bot_fx.chunks(date(2023, 1, 1), date(2025, 6, 30)))
    assert parts[0][0] == date(2023, 1, 1)
    assert parts[-1][1] == date(2025, 6, 30)
    for (_, prev_end), (next_start, _) in zip(parts, parts[1:], strict=False):
        assert (next_start - prev_end).days == 1


def test_load_twice_upserts_correction(payload, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    bot_fx.load(payload, warehouse, FETCHED_AT, pipelines)

    corrected = copy.deepcopy(payload)
    detail(corrected)[0]["rate"] = "35.0000000"
    bot_fx.load(corrected, warehouse, FETCHED_AT, pipelines)

    rows = read_table_dir(table_dir(warehouse, bot_fx.TABLE), order_by="rate_date desc")
    assert len(rows) == len(detail(payload))
    assert rows[0]["rate_date"] == date.fromisoformat(detail(payload)[0]["period"])
    assert rows[0]["thb_per_usd"] == 35.0
