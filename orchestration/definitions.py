"""Dagster entry point.

uv run dagster dev -m orchestration.definitions                  # local UI
uv run dagster job execute -m orchestration.definitions -j daily # what GitHub Actions runs
"""

from __future__ import annotations

from dagster import AssetSelection, Definitions, ScheduleDefinition, define_asset_job
from dotenv import load_dotenv

from orchestration.assets import (
    BRONZE_ASSETS,
    Lakehouse,
    build_transform_asset,
    dbt_manifest,
    eppo_retail_price_monthly,
)
from orchestration.checks import bronze_freshness

load_dotenv()

dbt_build_and_publish = build_transform_asset(dbt_manifest())

# EPPO is loaded by hand, so the daily job runs everything except it. The freshness check still
# covers EPPO and fails the run once the workbook is more than 75 days old.
daily = define_asset_job(
    "daily",
    selection=AssetSelection.assets(*BRONZE_ASSETS, dbt_build_and_publish)
    | AssetSelection.checks(bronze_freshness),
    description="Load Brent, BOT and Bangchak, rebuild silver and gold, check freshness.",
)

# Bangchak posts the day's prices before 05:00; BOT's rate for the previous business day and
# Brent's previous close are out by then too. GitHub Actions runs the same job on its own cron.
daily_schedule = ScheduleDefinition(
    job=daily, cron_schedule="0 7 * * *", execution_timezone="Asia/Bangkok"
)

defs = Definitions(
    assets=[*BRONZE_ASSETS, eppo_retail_price_monthly, dbt_build_and_publish],
    asset_checks=[bronze_freshness],
    jobs=[daily],
    schedules=[daily_schedule],
    resources={"lakehouse": Lakehouse()},
)
