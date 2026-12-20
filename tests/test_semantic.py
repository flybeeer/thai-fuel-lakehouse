"""Metrics return the right numbers on small hand-made gold and silver tables.

Only `dbt parse` runs here, so the tables can hold the awkward cases the fixtures lack. The CI
job `dashboard` covers the path from a full build to the site.
"""

import csv
import json

import duckdb
import pytest

from semantic.export import EmptyExportError, Metrics, export
from transform.build import Paths, parse

TABLES = """
create schema gold;
create schema silver;
create table gold.dim_date as
    select cast(generate_series as date) as date_day
    from generate_series(timestamp '2006-01-01', timestamp '2009-12-31', interval 1 day);
create table gold.dim_product as from (values
    ('diesel_b7', 'diesel', 'THB/litre'),
    ('gasoline_95', 'gasoline', 'THB/litre'),
    ('lpg_cooking', 'lpg', 'THB/kg')
) t(product_code, fuel_group, unit);
-- Diesel has no Brent price in its first month; LPG is sold by the kilogram.
create table gold.fct_retail_price_monthly as from (values
    (date '2007-07-01', 'diesel_b7', 'THB/litre', 20.0, null, null),
    (date '2007-08-01', 'diesel_b7', 'THB/litre', 30.0, 15.0, 15.0),
    (date '2008-07-01', 'diesel_b7', 'THB/litre', 25.0, 20.0, 5.0),
    (date '2007-08-01', 'gasoline_95', 'THB/litre', 40.0, 15.0, 25.0),
    (date '2007-08-01', 'lpg_cooking', 'THB/kg', 1000.0, 15.0, null)
) t(price_month, product_code, unit, retail_wavg_thb, brent_thb_per_litre_avg,
    retail_minus_brent_thb_per_litre);
-- The second product has no mapping to a product_code yet.
-- OFFO lists no structure for the unmapped product, so it has no oil fund or excise.
create table gold.fct_pump_price_daily as from (values
    (date '2008-07-01', 'diesel_b7', 'Hi Diesel S', 38.0, 20.0, date '2008-06-26', -0.92, 7.612,
     2.486),
    (date '2008-07-01', null, 'New Fuel', 50.0, 32.0, null, null, null, 3.271)
) t(price_date, product_code, bangchak_product_name, pump_price_thb_per_litre,
    pump_minus_brent_thb_per_litre, oil_fund_effective_date, oil_fund_thb_per_litre,
    excise_tax_thb_per_litre, vat_thb_per_litre);
create table gold.zone_event as from (values
    (timestamptz '2008-07-01 01:00:00+00', 'mongstad', 'enter'),
    (timestamptz '2008-07-01 09:00:00+00', 'mongstad', 'exit')
) t(event_at, terminal_code, event_type);
create table silver.brent_daily as from (values
    (date '2007-08-01', 70.0), (date '2007-08-02', 80.0)
) t(trade_date, spot_usd_per_bbl);
create table silver.usd_thb_daily as from (values
    (date '2007-08-01', 34.0), (date '2007-08-02', 35.0)
) t(rate_date, thb_per_usd);
"""


@pytest.fixture(scope="module")
def paths(tmp_path_factory):
    paths = Paths.under(tmp_path_factory.mktemp("semantic"))
    parse(paths)
    with duckdb.connect(str(paths.duckdb_file)) as con:
        con.execute(TABLES)
    return paths


@pytest.fixture(scope="module")
def query(paths):
    metrics = Metrics(paths.target_dir)

    def run(names, group_by=()):
        with duckdb.connect(str(paths.duckdb_file), read_only=True) as con:
            return con.sql(metrics.sql(names, list(group_by))).order("all").fetchall()

    return run


@pytest.fixture(scope="module")
def exported(paths, tmp_path_factory):
    out = tmp_path_factory.mktemp("export")
    return export(paths, out), out


def read(path):
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def test_retail_price_leaves_out_products_sold_by_the_kilogram(query):
    assert query(["retail_price_thb_per_litre"], ["product"]) == [
        ("diesel_b7", 25.0),
        ("gasoline_95", 40.0),
    ]


def test_crude_share_only_compares_months_that_have_both_prices(query):
    rows = dict(query(["crude_share_of_retail_price"], ["product"]))
    # Diesel: (15 + 20) / (30 + 25). Its 20-baht month has no Brent price, so it must not count.
    assert rows["diesel_b7"] == pytest.approx(35 / 55)


def test_brent_and_exchange_rate_do_not_depend_on_the_number_of_products(query):
    assert query(["brent_usd_per_bbl", "usd_thb_rate"]) == [(75.0, 34.5)]


def test_only_entering_ships_count_as_arrivals(query):
    assert query(["tanker_arrivals"]) == [(1,)]


def test_year_on_year_change_compares_the_same_month(exported):
    _, out = exported
    rows = {
        (row["metric_time__month"], row["product"]): row for row in read(out / "retail_monthly.csv")
    }
    july = rows[("2008-07-01", "diesel_b7")]
    assert float(july["retail_price_yoy_change"]) == pytest.approx(0.25)
    assert july["product__fuel_group"] == "diesel"
    assert rows[("2007-08-01", "diesel_b7")]["retail_price_yoy_change"] == ""


def test_pump_prices_without_a_product_code_are_still_exported(exported):
    _, out = exported
    rows = {row["pump_price__bangchak_product_name"]: row for row in read(out / "pump_daily.csv")}
    assert float(rows["New Fuel"]["pump_price_thb_per_litre"]) == 50.0
    assert rows["New Fuel"]["product__fuel_group"] == ""


def test_every_saved_query_becomes_a_file(exported):
    rows, out = exported
    assert set(rows) == {"market_monthly", "pump_daily", "retail_monthly"}
    assert {path.stem for path in out.glob("*.csv")} == set(rows)


def test_every_metric_is_documented(exported):
    _, out = exported
    definitions = json.loads((out / "metrics.json").read_text(encoding="utf-8"))
    assert all(metric["label"] and metric["description"] for metric in definitions)


def test_an_empty_result_stops_the_export(paths, tmp_path):
    empty = Paths(paths.target_dir, paths.log_dir, tmp_path / "lakehouse.duckdb")
    with duckdb.connect(str(empty.duckdb_file)) as con:
        con.execute(TABLES)
        con.execute("delete from silver.brent_daily; delete from silver.usd_thb_daily")
    with pytest.raises(EmptyExportError, match="market_monthly"):
        export(empty, tmp_path / "out")


def test_pump_taxes_add_excise_and_vat_and_keep_a_subsidy_negative(exported):
    _, out = exported
    rows = {row["pump_price__bangchak_product_name"]: row for row in read(out / "pump_daily.csv")}
    diesel = rows["Hi Diesel S"]
    assert float(diesel["pump_oil_fund_thb_per_litre"]) == pytest.approx(-0.92)
    assert float(diesel["pump_taxes_thb_per_litre"]) == pytest.approx(7.612 + 2.486)
    assert diesel["pump_price__oil_fund_effective_date"] == "2008-06-26"
    assert rows["New Fuel"]["pump_oil_fund_thb_per_litre"] == ""
    assert rows["New Fuel"]["pump_price__oil_fund_effective_date"] == ""
    assert rows["New Fuel"]["pump_taxes_thb_per_litre"] == ""
