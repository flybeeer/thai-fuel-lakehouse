"""Where bronze lives and how to read it back (ADR-004: Iceberg, no catalog service)."""

from __future__ import annotations

import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dlt
import duckdb

BRONZE_DATASET = "bronze"
LOCAL_PREFIX = "file://"
GCS_PREFIX = "gs://"
GCS_SCOPE = "https://www.googleapis.com/auth/devstorage.read_write"
GCS_READ_SCOPE = "https://www.googleapis.com/auth/devstorage.read_only"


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


def duckdb_path(url: str) -> str:
    """A path DuckDB can open: ``gs://`` URLs as they are, ``file://`` URIs as local paths.

    ``Path.as_uri()`` gives ``file:///C:/x`` on Windows and ``file:///tmp/x`` on Linux, so
    stripping a fixed ``file:///`` would turn the Linux path relative.
    """
    if not url.startswith(LOCAL_PREFIX):
        return url
    path = url.removeprefix(LOCAL_PREFIX)
    if re.match(r"^/[A-Za-z]:", path):
        path = path[1:]
    return path


def adc_access_token(scope: str = GCS_SCOPE) -> str:
    """Short-lived OAuth token from Application Default Credentials.

    Locally that is the impersonated pipeline service account, in CI workload identity, so no
    key or HMAC secret exists anywhere. DuckDB's credential_chain provider only reads AWS
    credentials, which is why the token is passed explicitly.
    """
    import google.auth
    import google.auth.transport.requests

    credentials, _ = google.auth.default(scopes=[scope])
    credentials.refresh(google.auth.transport.requests.Request())
    return credentials.token


def duckdb_for(
    location: str, token: Callable[[], str] = adc_access_token
) -> duckdb.DuckDBPyConnection:
    """DuckDB connection with the iceberg extension, and GCS access when ``location`` needs it.

    The token lasts about an hour; open a new connection per job rather than keeping one.
    """
    con = duckdb.connect()
    con.execute("install iceberg; load iceberg; set unsafe_enable_version_guessing = true;")
    if location.startswith(GCS_PREFIX):
        register_gcs_token(con, token())
    return con


def register_gcs_token(con: duckdb.DuckDBPyConnection, token: str) -> None:
    """Let ``con`` read and write ``gs://`` with an OAuth bearer token (see adc_access_token)."""
    con.execute("install httpfs; load httpfs;")
    con.execute("create or replace secret lakehouse_gcs (type gcs, bearer_token ?)", [token])


def read_table_dir(directory: str, order_by: str | None = None) -> list[dict[str, Any]]:
    """Read a catalog-less Iceberg table with DuckDB, the same way dbt models will.

    Version guessing picks the newest metadata file; safe because each table has one writer.
    allow_moved_paths also fixes the file://C:/ URIs dlt writes on Windows.
    """
    path = duckdb_path(directory)
    con = duckdb_for(path)
    query = "select * from iceberg_scan(?, allow_moved_paths := true)"
    if order_by:
        query += f" order by {order_by}"
    cursor = con.execute(query, [path])
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
