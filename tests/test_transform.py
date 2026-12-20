"""dbt builds silver and gold from fixture-loaded bronze; tests gate the publish to Iceberg.

These run dbt in a subprocess against a local warehouse, so they take a few seconds each but
stay offline.
"""

import copy
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from ingestion import bangchak, bot_fx, brent, eppo, offo
from ingestion.lake import read_table_dir, table_dir
from streaming.config import AIS_MESSAGES
from streaming.consume import Batch, create_ais_table
from streaming.consume import load as load_stream
from tests.test_offo import fixture_payload as offo_fixture_payload
from transform.build import BuildFailedError, Paths, check_freshness, run
from transform.publish import Model, publish, publishable_models

FIXTURES = Path(__file__).parent / "fixtures"
FETCHED_AT = datetime(2026, 12, 13, 0, 0, tzinfo=UTC)
LITRES_PER_BARREL = 158.987294928
PRODUCTS_SEED = Path(__file__).parent.parent / "dbt" / "seeds" / "products.csv"


def payload(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))["payload"]


def load_bronze(warehouse, pipelines, bot_payload=None, fetched_at=FETCHED_AT):
    brent.load(payload("brent.json"), warehouse, fetched_at, pipelines)
    bot_fx.load(bot_payload or payload("bot_fx.json"), warehouse, fetched_at, pipelines)
    bangchak.load(payload("bangchak_redacted.json"), warehouse, fetched_at, pipelines)
    eppo.load(payload("eppo.json"), warehouse, fetched_at, pipelines)
    offo.load(offo_fixture_payload(), warehouse, fetched_at, pipelines)
    # No AIS message has arrived yet: the models must build on the empty table.
    create_ais_table(warehouse, pipelines)


def silver(warehouse, table, order_by=None):
    return read_table_dir(table_dir(warehouse, table, "silver"), order_by)


def gold(warehouse, table, order_by=None):
    return read_table_dir(table_dir(warehouse, table, "gold"), order_by)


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
    assert row["spot_usd_per_bbl"] == 95.42
    assert set(silver(built, "usd_thb_daily")[0]) == {
        "rate_date",
        "thb_per_usd",
        "source_last_updated",
        "fetched_at_utc",
    }


def test_publish_survives_changed_columns(tmp_path):
    # brent_daily lost and gained columns when EIA replaced Yahoo (ADR-014); the published table
    # already exists with the old ones.
    warehouse = (tmp_path / "warehouse").as_uri()
    model = Model("silver", "changed")
    for version, columns in (
        ("old", "1 as kept, 2.5 as dropped"),
        ("new", "3 as kept, 'x' as added"),
    ):
        duckdb_file = tmp_path / f"{version}.duckdb"
        with duckdb.connect(str(duckdb_file)) as con:
            con.execute(f"create schema silver; create table silver.changed as select {columns}")
        publish(duckdb_file, warehouse, [model], tmp_path / "dlt" / version)

    [row] = silver(warehouse, "changed")
    assert (row["kept"], row["added"]) == (3, "x")
    assert row.get("dropped") is None


def test_dim_product_lists_every_seeded_code(built):
    rows = gold(built, "dim_product")
    seeded = PRODUCTS_SEED.read_text(encoding="utf-8").split()[1:]
    assert len(rows) == len(seeded)
    flags = {row["product_code"]: (row["in_eppo"], row["in_bangchak"]) for row in rows}
    assert flags["gasoline_98_premium"] == (False, True)
    assert flags["lpg_cooking"] == (True, False)
    assert flags["diesel_b7"] == (True, True)


def test_daily_fact_converts_brent_with_that_days_rate(built):
    rows = gold(built, "fct_pump_price_daily")
    assert {row["product_code"] for row in rows} >= {"diesel_b7", "gasohol_95_e10"}
    for row in rows:
        assert row["fx_rate_date"] <= row["price_date"]
        assert row["brent_trade_date"] <= row["price_date"]
        expected = row["brent_usd_per_bbl"] * row["thb_per_usd"] / LITRES_PER_BARREL
        assert row["brent_thb_per_litre"] == pytest.approx(expected)
        gap = row["pump_price_thb_per_litre"] - expected
        assert row["pump_minus_brent_thb_per_litre"] == pytest.approx(gap)


def test_monthly_fact_keeps_every_eppo_row_and_skips_gap_for_kg(built):
    rows = gold(built, "fct_retail_price_monthly")
    assert len(rows) == len(silver(built, "eppo_retail_price_monthly"))
    for row in rows:
        if row["unit"] == "THB/kg":
            assert row["retail_minus_brent_thb_per_litre"] is None


def test_stale_sources_fail_freshness(tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    stale = datetime.now(UTC) - timedelta(days=10)
    load_bronze(warehouse, tmp_path / "dlt", fetched_at=stale)
    assert check_freshness(warehouse, Paths.under(tmp_path / "dbt")) != 0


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
        (
            row["price_thb_per_litre"],
            row["valid_from"],
            row["valid_to"],
            row["last_seen_on"],
            row["is_latest"],
        )
        for row in silver(warehouse, "bangchak_pump_price_history", "valid_from")
        if row["product_name"] == product
    ]
    fixture_price = bangchak.to_bronze(base, FETCHED_AT)[0]["price_today_thb"]
    assert history == [
        (fixture_price, date(2026, 12, 13), date(2026, 12, 14), date(2026, 12, 13), False),
        (30.0, date(2026, 12, 14), date(2026, 12, 16), date(2026, 12, 15), False),
        (31.5, date(2026, 12, 16), date(2026, 12, 18), date(2026, 12, 16), False),
        (30.0, date(2026, 12, 18), None, date(2026, 12, 18), True),
    ]

    # Gold has one row per day: the missed 17th keeps the 16th's price, and nothing runs past
    # the last day a price was seen.
    daily = [
        (row["price_date"], row["pump_price_thb_per_litre"])
        for row in gold(warehouse, "fct_pump_price_daily", "price_date")
        if row["bangchak_product_name"] == product
    ]
    assert daily == [
        (date(2026, 12, 13), fixture_price),
        (date(2026, 12, 14), 30.0),
        (date(2026, 12, 15), 30.0),
        (date(2026, 12, 16), 31.5),
        (date(2026, 12, 17), 31.5),
        (date(2026, 12, 18), 30.0),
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


def ais_row(minute, latitude, draught=8.0, mmsi=257000001, name="TEST TANKER"):
    """A position due north of Mongstad's longitude, so the latitude sets the distance."""
    received_at = FETCHED_AT + timedelta(minutes=minute)
    return {
        "event_id": f"{mmsi}-{minute}",
        "mmsi": mmsi,
        "received_at": received_at,
        "latitude": latitude,
        "longitude": 5.033,
        "speed_knots": 0.1,
        "course_degrees": None,
        "nav_status": 5,
        "imo": 9000001,
        "ship_name": name,
        "call_sign": None,
        "ship_type": 80,
        "length_m": 250,
        "beam_m": 44,
        "draught_m": draught,
        "destination": "MONGSTAD",
        "kafka_partition": 0,
        "kafka_offset": minute,
        "consumed_at_utc": received_at,
    }


def test_ais_models_build_empty_before_the_first_message(built):
    for schema, table in (
        ("silver", "ais_tanker_position"),
        ("gold", "dim_vessel"),
        ("gold", "zone_event"),
    ):
        assert read_table_dir(table_dir(built, table, schema)) == []


def test_zone_events_mark_each_crossing_once(tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    load_bronze(warehouse, pipelines)
    outside, inside = 60.95, 60.82  # about 15 km and 1 km from Mongstad
    rows = [
        ais_row(0, outside, name="OLD NAME"),
        ais_row(10, inside),
        ais_row(20, inside),
        ais_row(50, outside, draught=14.5),
        # Already moored the first time it is seen, and never seen leaving.
        ais_row(5, inside, mmsi=257000002),
    ]
    load_stream(Batch(rows={AIS_MESSAGES.name: rows}), warehouse, pipelines)

    run(warehouse, Paths.under(tmp_path / "dbt"), pipelines_dir=pipelines)

    events = [
        (
            row["mmsi"],
            row["terminal_code"],
            row["event_type"],
            row["event_at"] - FETCHED_AT,
            row["minutes_since_previous_position"],
            row["draught_m"],
        )
        for row in gold(warehouse, "zone_event", "mmsi, event_at")
    ]
    assert events == [
        (257000001, "mongstad", "enter", timedelta(minutes=10), 10.0, 8.0),
        (257000001, "mongstad", "exit", timedelta(minutes=50), 30.0, 14.5),
        (257000002, "mongstad", "enter", timedelta(minutes=5), None, 8.0),
    ]
    ship = gold(warehouse, "dim_vessel", "mmsi")[0]
    assert ship["ship_name"] == "TEST TANKER"
    assert ship["last_seen_at"] - ship["first_seen_at"] == timedelta(minutes=50)


def test_backfilled_days_lead_into_the_fetched_snapshots(tmp_path):
    # ADR-019: rows from Bangchak's price history page sit before the first fetch; a price that
    # carries on into the first fetch stays one interval.
    from ingestion import bangchak_backfill

    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    load_bronze(warehouse, pipelines)
    first = bangchak.to_bronze(payload("bangchak_redacted.json"), FETCHED_AT)[0]
    product, fetched_price = first["product_name"], first["price_today_thb"]
    source = f"{bangchak_backfill.PAGE} via thai-gas-price-notify@0123456789ab"
    rows = [
        {
            "snapshot_date": day,
            "product_name": product,
            "price_yesterday_thb": None,
            "price_today_thb": price,
            "price_tomorrow_thb": None,
            "announced_at_utc": None,
            "oil_price_id": None,
            "effective_note": None,
            "fetched_at_utc": datetime(2026, 12, 12, tzinfo=UTC),
            "backfill_source": source,
        }
        for day, price in [
            (date(2026, 12, 9), 30.0),
            (date(2026, 12, 11), fetched_price),
            (date(2026, 12, 12), fetched_price),
        ]
    ]
    bangchak_backfill.load(rows, warehouse, pipelines)

    run(warehouse, Paths.under(tmp_path / "dbt"), pipelines_dir=pipelines)

    history = [
        (row["price_thb_per_litre"], row["valid_from"], row["valid_to"], row["last_seen_on"])
        for row in silver(warehouse, "bangchak_pump_price_history", "valid_from")
        if row["product_name"] == product
    ]
    assert history == [
        (30.0, date(2026, 12, 9), date(2026, 12, 11), date(2026, 12, 9)),
        (fetched_price, date(2026, 12, 11), None, date(2026, 12, 13)),
    ]
    daily = [
        row["price_date"]
        for row in gold(warehouse, "fct_pump_price_daily", "price_date")
        if row["bangchak_product_name"] == product
    ]
    assert daily == [date(2026, 12, d) for d in range(9, 14)]


def test_pump_prices_carry_the_oil_fund_rate_in_force(built):
    # ADR-020: the 2026-12-13 fixture day takes OFFO's structure in force from 2026-11-26.
    rows = {row["bangchak_product_name"]: row for row in gold(built, "fct_pump_price_daily")}
    gasohol = rows["Gasohol 95 S EVO"]
    assert gasohol["oil_fund_effective_date"] == date(2026, 11, 26)
    assert gasohol["oil_fund_thb_per_litre"] == pytest.approx(3.43)
    assert gasohol["excise_tax_thb_per_litre"] == pytest.approx(6.75 + 0.675)
    assert gasohol["vat_thb_per_litre"] == pytest.approx(
        gasohol["pump_price_thb_per_litre"] * 7 / 107
    )
    # A subsidy stays negative; a product OFFO does not list has no fund or excise.
    assert rows["Hi Diesel S"]["oil_fund_thb_per_litre"] == pytest.approx(-0.92)
    assert rows["Hi Premium 98 Plus"]["oil_fund_thb_per_litre"] is None
    assert rows["Hi Premium 98 Plus"]["excise_tax_thb_per_litre"] is None


def test_oil_fund_rate_leaves_out_the_stale_b20_row_and_skipped_footnotes(built):
    rows = silver(built, "oil_fund_rate", "valid_from")
    b20 = [row["oil_fund_thb_per_litre"] for row in rows if row["product_code"] == "diesel_b20"]
    assert 0.87 not in b20  # "H-DIESEL B 20", the March 2025 structure every file repeats
    gasohol_91 = [row["valid_from"] for row in rows if row["product_code"] == "gasohol_91_e10"]
    assert date(2026, 5, 15) not in gasohol_91  # footnoted "2.39*" on that day
    latest = [row for row in rows if row["valid_to"] is None]
    assert {row["valid_from"] for row in latest} == {date(2026, 11, 26)}
