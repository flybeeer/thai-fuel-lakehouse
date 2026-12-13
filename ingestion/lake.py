"""Where bronze lives and how to read it back (ADR-004: Iceberg, no catalog service)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import dlt
import duckdb

BRONZE_DATASET = "bronze"
LOCAL_PREFIX = "file:///"


def warehouse_url() -> str:
    """Warehouse root: LAKEHOUSE_WAREHOUSE if set (local runs), else the GCS bucket."""
    explicit = os.getenv("LAKEHOUSE_WAREHOUSE", "").strip()
    if explicit:
        return explicit.rstrip("/")
    bucket = os.getenv("LAKEHOUSE_BUCKET", "").strip()
    if not bucket:
        raise RuntimeError("Set LAKEHOUSE_WAREHOUSE or LAKEHOUSE_BUCKET in .env")
    return f"gs://{bucket}"


def bronze_pipeline(name: str, warehouse: str, pipelines_dir: Path | None = None) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.filesystem(bucket_url=warehouse),
        dataset_name=BRONZE_DATASET,
        pipelines_dir=str(pipelines_dir) if pipelines_dir else None,
    )


def table_dir(warehouse: str, table: str, dataset: str = BRONZE_DATASET) -> str:
    return f"{warehouse.rstrip('/')}/{dataset}/{table}"


def read_table_dir(directory: str, order_by: str | None = None) -> list[dict[str, Any]]:
    """Read a catalog-less Iceberg table with DuckDB, the same way dbt models will.

    Version guessing picks the newest metadata file; safe because each table has one writer.
    allow_moved_paths also fixes the file://C:/ URIs dlt writes on Windows.
    """
    path = directory.removeprefix(LOCAL_PREFIX)
    con = duckdb.connect()
    con.execute("install iceberg; load iceberg; set unsafe_enable_version_guessing = true;")
    query = "select * from iceberg_scan(?, allow_moved_paths := true)"
    if order_by:
        query += f" order by {order_by}"
    cursor = con.execute(query, [path])
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
