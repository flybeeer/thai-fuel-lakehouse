"""Silver: dbt builds from fixture-loaded bronze, tests gate the publish, Iceberg gets the result.

These run dbt in a subprocess against a local warehouse, so they take a few seconds each but
stay offline.
"""

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import bangchak, bot_fx, brent, eppo
from ingestion.lake import read_table_dir, table_dir
from transform.build import BuildFailedError, Paths, run
from transform.publish import Model, publishable_models

FIXTURES = Path(__file__).parent / "fixtures"
FETCHED_AT = datetime(2026, 12, 13, 0, 0, tzinfo=UTC)
SILVER_TABLES = (
    "bangchak_pump_price_history",
    "brent_daily",
    "eppo_retail_price_monthly",
    "usd_thb_daily",
)


def payload(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))["payload"]


def load_bronze(warehouse, pipelines, bot_payload=None):
    brent.load(payload("brent.json"), warehouse, FETCHED_AT, pipelines)
    bot_fx.load(bot_payload or payload("bot_fx.json"), warehouse, FETCHED_AT, pipelines)
    bangchak.load(payload("bangchak_redacted.json"), warehouse, FETCHED_AT, pipelines)
    eppo.load(payload("eppo_p09_sample.json"), "P09.xls", warehouse, FETCHED_AT, pipelines)


def silver(warehouse, table, order_by=None):
    return read_table_dir(table_dir(warehouse, table, "silver"), order_by)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    """Bronze from every fixture, built and published twice to show the publish is idempotent."""
    root = tmp_path_factory.mktemp("silver")
    warehouse = (root / "warehouse").as_uri()
    pipelines = root / "dlt"
    load_bronze(warehouse, pipelines)
    run(warehouse, Paths.under(root / "dbt"), pipelines_dir=pipelines)
    run(warehouse, Paths.under(root / "dbt"), pipelines_dir=pipelines)
    return warehouse


def test_publishable_models_follow_meta_flag():
    manifest = {
        "nodes": {
            "model.p.b": node("model", "silver", "b", {"publish": "iceberg"}),
            "model.p.a": node("model", "silver", "a", {"publish": "iceberg"}),
            "model.p.private": node("model", "silver", "private", {}),
            "seed.p.s": node("seed", "main", "s", {"publish": "iceberg"}),
        }
    }
    assert publishable_models(manifest) == [Model("silver", "a"), Model("silver", "b")]


def node(resource_type, schema, alias, meta):
    return {
        "resource_type": resource_type,
        "schema": schema,
        "alias": alias,
        "config": {"meta": meta},
    }


@pytest.mark.parametrize(
    ("table", "bronze_table"),
    [
        ("brent_daily", brent.TABLE),
        ("usd_thb_daily", bot_fx.TABLE),
        ("bangchak_pump_price_history", bangchak.TABLE),
    ],
)
def test_one_silver_row_per_bronze_row(built, table, bronze_table):
    # The fixtures hold one Bangchak snapshot, so its history has one row per product. Running
    # build and publish twice must not double anything.
    assert len(silver(built, table)) == len(read_table_dir(table_dir(built, bronze_table)))


def test_eppo_units_come_from_the_seed(built):
    rows = silver(built, "eppo_retail_price_monthly")
    units = {row["product_code"]: row["unit"] for row in rows}
    assert units["lpg_cooking"] == "THB/kg"
    assert units["lpg_auto"] == "THB/litre"
    assert units["gasohol_95_e10"] == "THB/litre"
    assert len(rows) == len(read_table_dir(table_dir(built, eppo.TABLE)))


def test_silver_renames_carry_units(built):
    [row] = [r for r in silver(built, "brent_daily") if r["trade_date"] == date(2026, 11, 12)]
    assert row["close_usd_per_bbl"] == 95.82
    assert set(silver(built, "usd_thb_daily")[0]) == {
        "rate_date",
        "thb_per_usd",
        "source_last_updated",
        "fetched_at_utc",
    }


def snapshot(base, day, price_today):
    """The fixture payload as if fetched on ``day``, with one product's price changed."""
    changed = copy.deepcopy(base)
    changed[0]["OilDateNow"] = day.strftime("%d/%m/%Y")
    items = json.loads(changed[0]["OilList"])
    items[0]["PriceToday"] = price_today
    changed[0]["OilList"] = json.dumps(items)
    return changed, items[0]["OilName"].strip()


def test_bangchak_history_collapses_unchanged_days(tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    load_bronze(warehouse, pipelines)
    base = payload("bangchak_redacted.json")
    days = [date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 16), date(2026, 12, 18)]
    prices = [30.0, 30.0, 31.5, 30.0]  # unchanged, then a rise, then back after a missed day
    for day, price in zip(days, prices, strict=True):
        changed, product = snapshot(base, day, price)
        bangchak.load(changed, warehouse, FETCHED_AT, pipelines)

    run(warehouse, Paths.under(tmp_path / "dbt"), pipelines_dir=pipelines)

    history = [
        (row["price_thb_per_litre"], row["valid_from"], row["valid_to"], row["is_latest"])
        for row in silver(warehouse, "bangchak_pump_price_history", "valid_from")
        if row["product_name"] == product
    ]
    fixture_price = bangchak.to_bronze(base, FETCHED_AT)[0]["price_today_thb"]
    assert history == [
        (fixture_price, date(2026, 12, 13), date(2026, 12, 14), False),
        (30.0, date(2026, 12, 14), date(2026, 12, 16), False),
        (31.5, date(2026, 12, 16), date(2026, 12, 18), False),
        (30.0, date(2026, 12, 18), None, True),
    ]


def test_failed_test_blocks_publish(tmp_path):
    # A rate in satang instead of baht breaks the range test; nothing may reach silver.
    bad = copy.deepcopy(payload("bot_fx.json"))
    bad["result"]["data"]["data_detail"][0]["rate"] = "3401.4"
    warehouse = (tmp_path / "warehouse").as_uri()
    load_bronze(warehouse, tmp_path / "dlt", bot_payload=bad)

    with pytest.raises(BuildFailedError):
        run(warehouse, Paths.under(tmp_path / "dbt"), pipelines_dir=tmp_path / "dlt")

    assert not (tmp_path / "warehouse" / "silver").exists()
