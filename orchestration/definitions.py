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
    kafka_micro_batch,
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

# Bangchak posts the day's prices before 05:00, and BOT's rate for the previous business day is
# out by then too. EIA adds a week of Brent prices every Wednesday, US time. cron-job.org starts
# the same job in CI (ADR-010).
daily_schedule = ScheduleDefinition(
    job=daily, cron_schedule="0 7 * * *", execution_timezone="Asia/Bangkok"
)

# Producers run before this job in .github/workflows/stream.yml; the job only consumes.
stream = define_asset_job(
    "stream",
    selection=AssetSelection.assets(kafka_micro_batch),
    description="Consume Kafka event topics into bronze (micro-batch).",
)

# Every four hours keeps the free-tier service from idling off (24 h) and catches Bangchak's
# evening announcements before they take effect at 05:00.
# cron-job.org starts stream.yml in practice (ADR-010); this one serves `dagster dev`.
stream_schedule = ScheduleDefinition(
    job=stream, cron_schedule="0 3,7,11,15,19,23 * * *", execution_timezone="Asia/Bangkok"
)

defs = Definitions(
    assets=[*BRONZE_ASSETS, eppo_retail_price_monthly, dbt_build_and_publish, kafka_micro_batch],
    asset_checks=[bronze_freshness],
    jobs=[daily, stream],
    schedules=[daily_schedule, stream_schedule],
    resources={"lakehouse": Lakehouse()},
)
