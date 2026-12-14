"""Freshness of the bronze tables, judged from the data rather than from Dagster's run history.

GitHub Actions starts every run with an empty Dagster instance (ADR-002), so Dagster cannot
remember when a table was last materialized. dbt source freshness reads max(fetched_at_utc)
from each Iceberg table instead.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Iterable, Mapping
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    Failure,
    multi_asset_check,
)

from orchestration.assets import BRONZE_KEYS, Lakehouse, scratch_paths
from transform.build import check_freshness

CHECK_NAME = "source_freshness"


def source_key(unique_id: str) -> AssetKey:
    """``source.<project>.bronze.<table>`` -> ``bronze/<table>``."""
    *_, source_name, table = unique_id.split(".")
    return AssetKey([source_name, table])


def freshness_results(sources_json: Mapping[str, Any]) -> list[AssetCheckResult]:
    """One check result per source: pass, warn (passed=False, WARN) or error."""
    results = []
    for result in sources_json["results"]:
        status = result["status"]
        age_s = result.get("max_loaded_at_time_ago_in_s")
        results.append(
            AssetCheckResult(
                asset_key=source_key(result["unique_id"]),
                check_name=CHECK_NAME,
                passed=status == "pass",
                severity=AssetCheckSeverity.WARN if status == "warn" else AssetCheckSeverity.ERROR,
                metadata={
                    "status": status,
                    "max_loaded_at": str(result.get("max_loaded_at")),
                    "hours_since_load": round(age_s / 3600, 1) if age_s is not None else None,
                },
            )
        )
    return results


def stale(results: Iterable[AssetCheckResult]) -> list[str]:
    return [
        result.asset_key.to_user_string()
        for result in results
        if not result.passed and result.severity == AssetCheckSeverity.ERROR
    ]


@multi_asset_check(
    specs=[AssetCheckSpec(CHECK_NAME, asset=key) for key in BRONZE_KEYS],
    can_subset=False,
)
def bronze_freshness(lakehouse: Lakehouse):
    """dbt source freshness on bronze; fails the run when a source is past its error threshold."""
    with tempfile.TemporaryDirectory(prefix="dbt-freshness-") as directory:
        paths = scratch_paths(directory)
        check_freshness(lakehouse.url(), paths)
        sources = json.loads((paths.target_dir / "sources.json").read_text(encoding="utf-8"))
    results = freshness_results(sources)
    yield from results
    # Failing the step makes the GitHub Actions run fail, which is what sends an alert.
    if stale(results):
        raise Failure(f"stale bronze tables: {', '.join(stale(results))}")
