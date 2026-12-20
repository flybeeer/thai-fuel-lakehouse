"""One asset per Iceberg table: bronze from the dlt sources, silver and gold from dbt.

Silver and gold come from a single multi-asset because ADR-006 publishes them together, only
after the whole dbt build has passed its tests. Their lineage still comes from the dbt manifest,
so each table shows up with its own upstream tables.
"""

import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    ConfigurableResource,
    MaterializeResult,
    asset,
    multi_asset,
)

from ingestion import bangchak, bot_fx, brent, eppo, offo
from ingestion.lake import warehouse_url
from ingestion.outage import is_outage
from streaming.consume import TABLES, connect, run_until_idle
from transform.build import Paths, parse, run
from transform.publish import Model, publishable_models

BRONZE = "bronze"
# Windows long enough to refill a few missed days; upserts make the overlap harmless.
BOT_FX_DAYS = 14


class Lakehouse(ConfigurableResource):
    """Where the warehouse lives. Empty means LAKEHOUSE_WAREHOUSE or gs://$LAKEHOUSE_BUCKET."""

    warehouse: str = ""

    def url(self) -> str:
        return self.warehouse or warehouse_url()


def bronze_key(table: str) -> AssetKey:
    return AssetKey([BRONZE, table])


@asset(key=bronze_key(brent.TABLE), group_name=BRONZE, kinds={"dlt", "iceberg"})
def brent_spot_daily(lakehouse: Lakehouse) -> MaterializeResult:
    """Europe Brent spot prices from the US EIA, released weekly (ADR-014)."""
    today = datetime.now(UTC).date()
    payload = brent.fetch_raw()
    brent.validate(payload)
    brent.check_recent(payload, today)
    brent.load(payload, lakehouse.url(), since=brent.window_start(today))
    return MaterializeResult(
        metadata={
            "released_on": payload["released_on"],
            "latest_price_date": brent.latest_price_date(payload).isoformat(),
        }
    )


@asset(key=bronze_key(bot_fx.TABLE), group_name=BRONZE, kinds={"dlt", "iceberg"})
def bot_fx_daily(lakehouse: Lakehouse) -> MaterializeResult:
    """BOT USD/THB reference rates for the last two weeks, upserted on rate_date."""
    start, end = bot_fx.window(BOT_FX_DAYS, datetime.now(UTC).date())
    payload = bot_fx.fetch_range(start, end)
    bot_fx.load(payload, lakehouse.url())
    return MaterializeResult(metadata={"records_fetched": len(bot_fx.unpack(payload)[1])})


@asset(key=bronze_key(bangchak.TABLE), group_name=BRONZE, kinds={"dlt", "iceberg"})
def bangchak_price_snapshot(lakehouse: Lakehouse) -> MaterializeResult:
    """Today's Bangchak pump prices, one snapshot per day (unofficial API, contract-checked)."""
    payload = bangchak.fetch_raw()
    bangchak.load(payload, lakehouse.url())
    return MaterializeResult(metadata={"products": len(bangchak.unpack(payload)[1])})


def fetched_unless_down(
    context: AssetExecutionContext, site: str, fetch: Callable[[], Any]
) -> Any | None:
    """What ``fetch`` returns, or None with a warning when the site is down (5xx, no answer).

    For sources that change slowly: bronze keeps what it has and the run goes on to silver and
    gold. Their freshness thresholds still fail the run if an outage lasts.
    """
    try:
        return fetch()
    except httpx.HTTPError as error:
        if not is_outage(error):
            raise
        context.log.warning(f"{site} unavailable, bronze left as it was: {error}")
        return None


@asset(key=bronze_key(eppo.TABLE), group_name=BRONZE, kinds={"dlt", "iceberg"})
def eppo_retail_price_monthly(
    context: AssetExecutionContext, lakehouse: Lakehouse
) -> MaterializeResult:
    """EPPO Bangkok retail prices per month, from its open data catalog (ADR-016).

    The file changes about once a month; loading it daily costs one 550 KB download and picks up
    a new month, or a correction, the day it appears.

    When the catalog is down, bronze keeps the months it has and the run goes on: monthly data
    that is already 2-3 months behind should not hold back the daily sources, silver and gold.
    The freshness check still fails the run if the outage outlasts its error threshold.
    """
    payload = fetched_unless_down(context, "EPPO catalog", eppo.fetch_raw)
    if payload is None:
        return MaterializeResult(metadata={"skipped": "EPPO catalog unavailable"})
    eppo.load(payload, lakehouse.url())
    return MaterializeResult(
        metadata={
            "latest_month": eppo.latest_month(payload).isoformat(),
            "file_last_modified": payload["last_modified"] or "",
            "license": payload["license"] or "",
        }
    )


@asset(key=bronze_key(offo.TABLE), group_name=BRONZE, kinds={"dlt", "iceberg"})
def offo_price_structure(context: AssetExecutionContext, lakehouse: Lakehouse) -> MaterializeResult:
    """OFFO's price structure per fuel, with the oil fund rate (ADR-020).

    OFFO adds a file each time the oil fund committee changes its rates, and the catalog copies
    them late, sometimes weeks of files at once. Each run downloads only the files added to the
    catalog after the newest one in bronze.
    """
    added_after = offo.latest_file_added(lakehouse.url())
    payload = fetched_unless_down(
        context, "OFFO's files on the Government Data Catalog", lambda: offo.fetch_raw(added_after)
    )
    if payload is None:
        return MaterializeResult(metadata={"skipped": "OFFO's files unavailable"})
    if not payload["files"]:
        return MaterializeResult(metadata={"new_files": 0})
    offo.load(payload, lakehouse.url())
    return MaterializeResult(
        metadata={
            "new_files": len(payload["files"]),
            "latest_announcement": offo.latest_date(payload).isoformat(),
            "license": payload["license"] or "",
        }
    )


BRONZE_ASSETS = [
    brent_spot_daily,
    bot_fx_daily,
    bangchak_price_snapshot,
    eppo_retail_price_monthly,
    offo_price_structure,
]
BRONZE_KEYS = [
    bronze_key(table)
    for table in (brent.TABLE, bot_fx.TABLE, bangchak.TABLE, eppo.TABLE, offo.TABLE)
]


def model_key(model: Model) -> AssetKey:
    return AssetKey([model.schema, model.name])


def transform_specs(manifest: dict[str, Any]) -> list[AssetSpec]:
    """An AssetSpec per published dbt model, with its sources and models as dependencies.

    Seeds are left out: they live in the repo, not in the warehouse.
    """
    publishable = set(publishable_models(manifest))
    published = {
        unique_id: Model(schema=node["schema"], name=node["alias"])
        for unique_id, node in manifest["nodes"].items()
        if node["resource_type"] == "model"
        and Model(schema=node["schema"], name=node["alias"]) in publishable
    }
    sources = {
        unique_id: AssetKey([source["source_name"], source["name"]])
        for unique_id, source in manifest["sources"].items()
    }
    specs = []
    for unique_id, model in published.items():
        node = manifest["nodes"][unique_id]
        upstream = node["depends_on"]["nodes"]
        deps = [sources[up] for up in upstream if up in sources]
        deps += [model_key(published[up]) for up in upstream if up in published]
        specs.append(
            AssetSpec(
                key=model_key(model),
                deps=deps,
                group_name=model.schema,
                kinds={"dbt", "duckdb", "iceberg"},
                description=node.get("description") or None,
            )
        )
    return in_dependency_order(specs)


def in_dependency_order(specs: list[AssetSpec]) -> list[AssetSpec]:
    """Upstream tables first: a multi-asset must report a table before the ones built from it."""
    by_key = {spec.key: spec for spec in specs}
    ordered: list[AssetSpec] = []
    placed: set[AssetKey] = set()

    def place(spec: AssetSpec) -> None:
        if spec.key in placed:
            return
        for dep in sorted(spec.deps, key=lambda dep: dep.asset_key.path):
            if dep.asset_key in by_key:
                place(by_key[dep.asset_key])
        placed.add(spec.key)
        ordered.append(spec)

    for spec in sorted(specs, key=lambda spec: spec.key.path):
        place(spec)
    return ordered


def scratch_paths(directory: str) -> Paths:
    """dbt target, logs and DuckDB file in a directory of this run's own.

    A shared dbt/target would let two runs, or a run and a test, overwrite each other's DuckDB
    file between build and publish.
    """
    return Paths.under(Path(directory))


def dbt_manifest() -> dict[str, Any]:
    # Every Dagster step process imports the definitions, so parses run side by side.
    with tempfile.TemporaryDirectory(prefix="dbt-parse-") as directory:
        return parse(scratch_paths(directory))


def build_transform_asset(manifest: dict[str, Any]):
    specs = transform_specs(manifest)

    @multi_asset(specs=specs, name="dbt_build_and_publish", can_subset=False)
    def dbt_build_and_publish(context: AssetExecutionContext, lakehouse: Lakehouse):
        """dbt build on a fresh DuckDB file, then publish every model if all tests passed."""
        with tempfile.TemporaryDirectory(prefix="dbt-build-") as directory:
            loads = run(lakehouse.url(), scratch_paths(directory))
        context.log.info("published in %d load package(s)", len(loads))
        for spec in specs:
            yield MaterializeResult(asset_key=spec.key)

    return dbt_build_and_publish


# Kafka micro-batch consumer (ADR-007): one step lands every event topic in bronze.
STREAM_TABLES = tuple(TABLES.values())


@multi_asset(
    specs=[
        AssetSpec(bronze_key(table), group_name=BRONZE, kinds={"kafka", "dlt", "iceberg"})
        for table in STREAM_TABLES
    ],
    name="kafka_micro_batch",
    can_subset=False,
)
def kafka_micro_batch(context: AssetExecutionContext, lakehouse: Lakehouse):
    """Consume the event topics until caught up; bad messages go to the DLQ."""
    consumer, producer, deserializers = connect()
    try:
        batches = run_until_idle(consumer, producer, deserializers, lakehouse.url())
    finally:
        consumer.close()
    rows = {table: 0 for table in STREAM_TABLES}
    for batch in batches:
        for topic, records in batch.rows.items():
            rows[TABLES[topic]] += len(records)
    dead = sum(len(batch.dead) for batch in batches)
    context.log.info("%d batch(es), %s rows, %d dead letter(s)", len(batches), rows, dead)
    for table in STREAM_TABLES:
        yield MaterializeResult(
            asset_key=bronze_key(table),
            metadata={"rows_consumed": rows[table], "dead_letters_in_run": dead},
        )
