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


def test_chunks_respect_31_day_limit_without_gaps():
    parts = list(bot_fx.chunks(date(2003, 1, 1), date(2003, 12, 31)))
    assert parts[0] == (date(2003, 1, 1), date(2003, 1, 31))
    assert parts[-1][1] == date(2003, 12, 31)
    assert all((end - start).days + 1 <= 31 for start, end in parts)
    for (_, prev_end), (next_start, _) in zip(parts, parts[1:], strict=False):
        assert (next_start - prev_end).days == 1


def test_years_slice_partial_first_and_last_year():
    assert list(bot_fx.years(date(2024, 6, 15), date(2026, 2, 1))) == [
        (date(2024, 6, 15), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2025, 12, 31)),
        (date(2026, 1, 1), date(2026, 2, 1)),
    ]


def test_fetch_range_merges_chunks_and_paces_calls(payload):
    calls, sleeps = [], []

    def fake_fetch(start, end):
        calls.append((start, end))
        chunk = copy.deepcopy(payload)
        detail(chunk)[:] = [{"period": start.isoformat(), "rate": "34.0000000"}]
        return chunk

    merged = bot_fx.fetch_range(
        date(2026, 1, 1), date(2026, 3, 15), fetch=fake_fetch, sleep=sleeps.append, interval=19
    )
    assert len(calls) == 3
    assert sleeps == [19, 19]
    assert [r["period"] for r in detail(merged)] == ["2026-01-01", "2026-02-01", "2026-03-04"]


def test_fetch_range_stops_on_bad_chunk(payload):
    def bad_fetch(start, end):
        return {"result": {"error": "changed"}}

    with pytest.raises(SchemaChangedError):
        bot_fx.fetch_range(date(2026, 1, 1), date(2026, 1, 10), fetch=bad_fetch, sleep=print)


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
