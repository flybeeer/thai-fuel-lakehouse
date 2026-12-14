"""Copy tested dbt models from the build's DuckDB file to Iceberg tables in the warehouse.

This is the publish step of write-audit-publish (ADR-006): dbt writes to a throwaway DuckDB
file, dbt tests audit it, and only then do the tables replace <warehouse>/<schema>/<model>.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import dlt
import duckdb

PUBLISH_FLAG = "iceberg"


@dataclass(frozen=True)
class Model:
    schema: str
    name: str


def publishable_models(manifest: dict[str, Any]) -> list[Model]:
    """Models whose dbt config sets ``meta.publish: iceberg``, in a stable order."""
    models = {
        Model(schema=node["schema"], name=node["alias"])
        for node in manifest["nodes"].values()
        if node["resource_type"] == "model"
        and node["config"].get("meta", {}).get("publish") == PUBLISH_FLAG
    }
    return sorted(models, key=lambda model: (model.schema, model.name))


def read_manifest(target_dir: Path) -> dict[str, Any]:
    return json.loads((target_dir / "manifest.json").read_text(encoding="utf-8"))


def publish(
    duckdb_file: Path,
    warehouse: str,
    models: list[Model],
    pipelines_dir: Path | None = None,
) -> list[Any]:
    """Replace each model's Iceberg table with the rows dbt just built and tested.

    Replace writes a new Iceberg snapshot, so earlier versions stay readable until expired.
    """
    con = duckdb.connect(str(duckdb_file), read_only=True)
    try:
        con.execute("set TimeZone = 'UTC'")
        results = []
        for schema in sorted({model.schema for model in models}):
            pipeline = dlt.pipeline(
                pipeline_name=f"publish_{schema}",
                destination=dlt.destinations.filesystem(bucket_url=warehouse),
                dataset_name=schema,
                pipelines_dir=str(pipelines_dir) if pipelines_dir else None,
            )
            resources = [
                dlt.resource(
                    con.table(f"{schema}.{model.name}").to_arrow_table(),
                    name=model.name,
                    write_disposition="replace",
                    table_format="iceberg",
                    file_format="parquet",
                )
                for model in models
                if model.schema == schema
            ]
            results.append(pipeline.run(resources))
        return results
    finally:
        con.close()
