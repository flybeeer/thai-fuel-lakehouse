"""Dagster: lineage from the dbt manifest, the daily job's shape, and freshness reporting."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import yaml
from dagster import AssetCheckSeverity, AssetKey, AssetSpec, materialize

from ingestion import bangchak, bot_fx, brent, eppo, offo
from ingestion.outage import is_outage
from orchestration.assets import (
    Lakehouse,
    build_transform_asset,
    in_dependency_order,
    transform_specs,
)
from orchestration.checks import freshness_results, source_key, stale
from streaming.consume import create_ais_table
from tests.test_offo import fixture_payload as offo_fixture_payload
from transform.build import DBT_DIR, Paths, parse

FIXTURES = Path(__file__).parent / "fixtures"


def key(path: str) -> AssetKey:
    return AssetKey(path.split("/"))


@pytest.fixture(scope="module")
def manifest(tmp_path_factory):
    return parse(Paths.under(tmp_path_factory.mktemp("parse")))


def test_lineage_follows_dbt_refs_and_sources(manifest):
    deps = {
        spec.key.to_user_string(): sorted(dep.asset_key.to_user_string() for dep in spec.deps)
        for spec in transform_specs(manifest)
    }
    assert deps["silver/usd_thb_daily"] == ["bronze/bot_fx_daily"]
    assert deps["silver/eppo_retail_price_monthly"] == ["bronze/eppo_retail_price_monthly"]
    assert deps["gold/fct_pump_price_daily"] == [
        "silver/bangchak_pump_price_history",
        "silver/brent_daily",
        "silver/oil_fund_rate",
        "silver/usd_thb_daily",
    ]
    assert deps["silver/oil_fund_rate"] == ["bronze/offo_price_structure"]
    # Seeds are files in the repo, not warehouse tables, so they are not dependencies.
    assert deps["gold/dim_product"] == []


def test_specs_come_upstream_first(manifest):
    seen: set[AssetKey] = set()
    for spec in transform_specs(manifest):
        assert all(dep.asset_key in seen or dep.asset_key.path[0] == "bronze" for dep in spec.deps)
        seen.add(spec.key)


def test_dependency_order_is_stable_and_complete():
    specs = [
        AssetSpec(key("gold/b"), deps=[key("silver/a")]),
        AssetSpec(key("silver/a"), deps=[key("bronze/x")]),
        AssetSpec(key("gold/c"), deps=[key("gold/b"), key("silver/a")]),
    ]
    ordered = [spec.key.to_user_string() for spec in in_dependency_order(specs)]
    assert ordered == ["silver/a", "gold/b", "gold/c"]


def test_daily_job_loads_bronze_builds_and_checks():
    from orchestration.definitions import defs

    job = defs.resolve_job_def("daily")
    steps = {node.name for node in job.graph.nodes}
    assert steps == {
        "bronze__brent_spot_daily",
        "bronze__bot_fx_daily",
        "bronze__bangchak_price_snapshot",
        "bronze__eppo_retail_price_monthly",
        "bronze__offo_price_structure",
        "dbt_build_and_publish",
        "bronze_freshness",
    }


def freshness_json(statuses):
    return {
        "results": [
            {
                "unique_id": f"source.thai_fuel_lakehouse.bronze.{table}",
                "status": status,
                "max_loaded_at": "2026-12-14T00:00:00+00:00",
                "max_loaded_at_time_ago_in_s": 7200.0,
            }
            for table, status in statuses.items()
        ]
    }


def test_freshness_maps_dbt_status_to_check_severity():
    results = freshness_results(
        freshness_json(
            {"brent_daily": "pass", "bot_fx_daily": "warn", "bangchak_price_snapshot": "error"}
        )
    )
    by_table = {result.asset_key.path[-1]: result for result in results}
    assert by_table["brent_daily"].passed
    assert not by_table["bot_fx_daily"].passed
    assert by_table["bot_fx_daily"].severity == AssetCheckSeverity.WARN
    assert by_table["bangchak_price_snapshot"].severity == AssetCheckSeverity.ERROR
    assert by_table["brent_daily"].metadata["hours_since_load"].value == 2.0
    assert stale(results) == ["bronze/bangchak_price_snapshot"]


def test_source_key_drops_project_name():
    assert source_key("source.thai_fuel_lakehouse.bronze.brent_daily") == key("bronze/brent_daily")


def payload(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))["payload"]


def test_transform_asset_materializes_every_table(manifest, tmp_path):
    # The whole dbt build and publish, run by Dagster, on fixture-loaded bronze.
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    fetched_at = datetime.now(UTC) - timedelta(hours=1)
    brent.load(payload("brent.json"), warehouse, fetched_at, pipelines)
    bot_fx.load(payload("bot_fx.json"), warehouse, fetched_at, pipelines)
    bangchak.load(payload("bangchak_redacted.json"), warehouse, fetched_at, pipelines)
    eppo.load(payload("eppo.json"), warehouse, fetched_at, pipelines)
    offo.load(offo_fixture_payload(), warehouse, fetched_at, pipelines)
    create_ais_table(warehouse, pipelines)

    shared_file = DBT_DIR / "target" / "lakehouse.duckdb"
    before = shared_file.stat().st_mtime_ns if shared_file.exists() else None

    transform = build_transform_asset(manifest)
    result = materialize([transform], resources={"lakehouse": Lakehouse(warehouse=warehouse)})

    # Runs build in a directory of their own: a shared DuckDB file let this very test overwrite
    # a real run's tables between its build and its publish.
    after = shared_file.stat().st_mtime_ns if shared_file.exists() else None
    assert after == before

    assert result.success
    materialized = {
        event.asset_key.to_user_string() for event in result.get_asset_materialization_events()
    }
    assert materialized == {spec.key.to_user_string() for spec in transform_specs(manifest)}


def test_stream_job_only_consumes():
    from orchestration.definitions import defs

    job = defs.resolve_job_def("stream")
    assert {node.name for node in job.graph.nodes} == {"kafka_micro_batch"}


def test_kafka_asset_reports_rows_per_table(tmp_path, monkeypatch):
    # Real consumer loop and bronze write; only the Kafka clients are fakes.
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from kafka_fakes import FakeConsumer, FakeProducer, as_messages, deserializers, produced

    from orchestration import assets
    from orchestration.assets import kafka_micro_batch

    registry = SchemaRegistryClient.new_client({"url": "mock://orchestration-tests"})
    consumer = FakeConsumer(as_messages(produced(registry)))
    # Patched where the asset looks it up: assets imports connect by name.
    monkeypatch.setattr(
        assets, "connect", lambda: (consumer, FakeProducer(), deserializers(registry))
    )
    consumer.close = lambda: None

    warehouse = (tmp_path / "warehouse").as_uri()
    result = materialize(
        [kafka_micro_batch], resources={"lakehouse": Lakehouse(warehouse=warehouse)}
    )

    assert result.success
    rows = {
        event.asset_key.to_user_string(): event.materialization.metadata["rows_consumed"].value
        for event in result.get_asset_materialization_events()
    }
    assert rows == {
        "bronze/market_ticks": 1,
        "bronze/pump_price_changed": 1,
        "bronze/ais_tanker_position": 0,
    }
    assert consumer.commits == 1


@pytest.mark.parametrize("name", ["daily", "stream"])
def test_workflows_are_started_only_through_the_api(name):
    # cron-job.org dispatches them (ADR-010); a GitHub cron next to it would start runs twice.
    path = Path(__file__).parents[1] / ".github" / "workflows" / f"{name}.yml"
    workflow = yaml.safe_load(path.read_text(encoding="utf-8"))

    # YAML 1.1 reads the key `on` as the boolean True.
    assert list(workflow[True]) == ["workflow_dispatch"]


def test_stream_fetches_bangchak_only_when_asked():
    path = Path(__file__).parents[1] / ".github" / "workflows" / "stream.yml"
    workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
    announcements = workflow[True]["workflow_dispatch"]["inputs"]["announcements"]
    steps = {step.get("name"): step for step in workflow["jobs"]["stream"]["steps"]}

    assert announcements["type"] == "boolean"
    assert steps["Produce Bangchak price announcements"]["if"] == "inputs.announcements"


def http_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", eppo.CATALOG_API)
    return httpx.HTTPStatusError(
        f"{status}", request=request, response=httpx.Response(status, request=request)
    )


@pytest.mark.parametrize(
    ("error", "outage"),
    [
        (http_error(522), True),
        (http_error(503), True),
        (httpx.ConnectTimeout("timed out"), True),
        (http_error(404), False),
        (http_error(403), False),
        (ValueError("not http"), False),
    ],
)
def test_eppo_outage_is_a_server_or_network_failure(error, outage):
    assert is_outage(error) is outage


def run_eppo_asset(tmp_path, monkeypatch, error):
    from orchestration.assets import eppo_retail_price_monthly

    def fail():
        raise error

    monkeypatch.setattr(eppo, "fetch_raw", fail)
    warehouse = (tmp_path / "warehouse").as_uri()
    return materialize(
        [eppo_retail_price_monthly],
        resources={"lakehouse": Lakehouse(warehouse=warehouse)},
        raise_on_error=False,
    )


def test_eppo_outage_keeps_bronze_and_lets_the_run_go_on(tmp_path, monkeypatch):
    # catalog.eppo.go.th answered 522 on 2026-12-19 and 2026-12-20 and failed both daily runs.
    result = run_eppo_asset(tmp_path, monkeypatch, http_error(522))

    assert result.success
    [event] = result.get_asset_materialization_events()
    assert "catalog unavailable" in event.materialization.metadata["skipped"].value
    assert not (tmp_path / "warehouse").exists()


def test_eppo_client_error_still_fails_the_run(tmp_path, monkeypatch):
    result = run_eppo_asset(tmp_path, monkeypatch, http_error(404))

    assert not result.success


def test_offo_outage_keeps_bronze_and_lets_the_run_go_on(tmp_path, monkeypatch):
    from orchestration.assets import offo_price_structure

    def fail(*args, **kwargs):
        raise http_error(503)

    monkeypatch.setattr(offo, "fetch_raw", fail)
    result = materialize(
        [offo_price_structure],
        resources={"lakehouse": Lakehouse(warehouse=(tmp_path / "warehouse").as_uri())},
    )
    assert result.success
    [event] = result.get_asset_materialization_events()
    assert "unavailable" in event.materialization.metadata["skipped"].value


def test_offo_asset_with_no_new_files_loads_nothing(tmp_path, monkeypatch):
    from orchestration.assets import offo_price_structure

    monkeypatch.setattr(offo, "fetch_raw", lambda added_after: {"license": "l", "files": []})
    warehouse = tmp_path / "warehouse"
    result = materialize(
        [offo_price_structure], resources={"lakehouse": Lakehouse(warehouse=warehouse.as_uri())}
    )
    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.materialization.metadata["new_files"].value == 0
    assert not warehouse.exists()
