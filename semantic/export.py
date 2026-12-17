"""Run the saved queries of the semantic layer on a finished dbt build and write CSV files.

    python -m transform.build --no-publish   # or any build that leaves dbt/target behind
    python -m semantic.export                # writes dashboard/src/data/<query>.csv

MetricFlow only turns a saved query into SQL here. The SQL runs on a read-only connection to the
build's DuckDB file, so an export cannot change the data it reports on.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import duckdb
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.render.duckdb_renderer import DuckDbSqlPlanRenderer
from metricflow_semantics.model.dbt_manifest_parser import (
    parse_manifest_from_dbt_generated_manifest,
)
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup

from transform.build import DBT_DIR, REPO_DIR, Paths

EXPORT_DIR = REPO_DIR / "dashboard" / "src" / "data"


class EmptyExportError(RuntimeError):
    pass


class CompileOnlyClient:
    """Tells MetricFlow which SQL dialect to write; it has no connection to run anything.

    The `mf` command needs dbt's adapter and a manifest in dbt/target. The daily job builds in a
    temporary directory instead (ADR-006), which this makes possible.
    """

    sql_engine_type = SqlEngine.DUCKDB
    sql_plan_renderer = DuckDbSqlPlanRenderer()


class Metrics:
    def __init__(self, target_dir: Path) -> None:
        raw = (target_dir / "semantic_manifest.json").read_text(encoding="utf-8")
        self._manifest = parse_manifest_from_dbt_generated_manifest(manifest_json_string=raw)
        self._engine = MetricFlowEngine(
            semantic_manifest_lookup=SemanticManifestLookup(self._manifest),
            sql_client=CompileOnlyClient(),
        )

    @property
    def saved_queries(self) -> list[str]:
        return sorted(query.name for query in self._manifest.saved_queries)

    @property
    def definitions(self) -> list[dict[str, str | None]]:
        return [
            {"name": metric.name, "label": metric.label, "description": metric.description}
            for metric in sorted(self._manifest.metrics, key=lambda metric: metric.name)
        ]

    def saved_query_sql(self, name: str) -> str:
        return self._sql(MetricFlowQueryRequest.create(saved_query_name=name))

    def group_bys(self, metric: str) -> list[str]:
        """Every name ``metric`` can be grouped by, time in each granularity included."""
        items = self._engine.list_group_bys([metric], include_derived_time_granularities=True)
        # Entities, such as product, carry only a name.
        return sorted({getattr(item, "dunder_name", None) or item.name for item in items})

    def sql(
        self,
        metrics: list[str],
        group_by: list[str],
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> str:
        """SQL for an ad hoc query, with names as in `mf query --metrics ... --group-by ...`."""
        return self._sql(
            MetricFlowQueryRequest.create(
                metric_names=metrics,
                group_by_names=group_by,
                time_constraint_start=start,
                time_constraint_end=end,
            )
        )

    def _sql(self, request: MetricFlowQueryRequest) -> str:
        return self._engine.explain(request).sql_statement.sql


def export(paths: Paths, out_dir: Path, exclude: frozenset[str] = frozenset()) -> dict[str, int]:
    """Write one CSV per saved query, and the metric definitions; return the rows per query.

    Saved queries named in ``exclude`` are not run, so their data never reaches ``out_dir``.
    """
    metrics = Metrics(paths.target_dir)
    unknown = exclude - set(metrics.saved_queries)
    if unknown:
        # A misspelt name would otherwise let the data it was meant to hold back through.
        raise ValueError(f"no saved query named {', '.join(sorted(unknown))}")
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = {}
    con = duckdb.connect(str(paths.duckdb_file), read_only=True)
    try:
        con.execute("set TimeZone = 'UTC'")
        for name in metrics.saved_queries:
            if name in exclude:
                continue
            result = con.sql(metrics.saved_query_sql(name)).order("all")
            rows[name] = len(result)
            if not rows[name]:
                # An empty file would turn into a dashboard that builds fine and shows nothing.
                raise EmptyExportError(f"saved query {name} returned no rows")
            # Every exported time is a whole day or month, so the files carry plain dates.
            result.write_csv(str(out_dir / f"{name}.csv"), timestamp_format="%Y-%m-%d")
    finally:
        con.close()
    (out_dir / "metrics.json").write_text(
        json.dumps(metrics.definitions, indent=2), encoding="utf-8"
    )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=EXPORT_DIR, help="directory for the files")
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="SAVED_QUERY",
        help="skip a saved query; repeat for more (the public site leaves out pump_daily, ADR-015)",
    )
    args = parser.parse_args()
    target = Paths.under(DBT_DIR / "target")
    for name, rows in export(target, args.out, frozenset(args.exclude)).items():
        print(f"{name}: {rows} rows")


if __name__ == "__main__":
    main()
