"""Week-2 Iceberg catalog spike (timebox 2 h). Outcome is recorded in docs/adr/001 and 004.

Checks two write paths against a local warehouse and reads the result back with DuckDB:

  A. PyIceberg SqlCatalog (SQLite file) + table.upsert
  B. dlt filesystem destination with table_format="iceberg" and write_disposition="merge"

Each path loads the same batch twice; the row count must not change (idempotency rule).
Point --warehouse at gs://<bucket>/spike to repeat the check on GCS once Terraform is applied.

    uv run --extra iceberg python scripts/spike_iceberg.py [--warehouse PATH_OR_URI]
"""

from __future__ import annotations

import argparse
import shutil
import tempfile
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

ROWS: list[dict[str, Any]] = [
    {"price_date": "2026-12-01", "product": "gasohol_95", "price_thb": 35.05},
    {"price_date": "2026-12-01", "product": "diesel_b7", "price_thb": 32.94},
    {"price_date": "2026-12-02", "product": "gasohol_95", "price_thb": 35.45},
]


def batch() -> pa.Table:
    schema = pa.schema(
        [
            pa.field("price_date", pa.string(), nullable=False),
            pa.field("product", pa.string(), nullable=False),
            pa.field("price_thb", pa.float64()),
        ]
    )
    return pa.Table.from_pylist(ROWS, schema=schema)


def duckdb_count(metadata_location: str) -> int:
    con = duckdb.connect()
    con.execute("install iceberg; load iceberg;")
    return con.execute("select count(*) from iceberg_scan(?)", [metadata_location]).fetchone()[0]


def duckdb_count_table_dir(table_dir: str) -> int:
    """Read a catalog-less table the way silver models will: scan the table directory.

    allow_moved_paths resolves data files relative to the directory, which also fixes the
    file://C:/ URIs dlt writes into metadata on Windows. Version guessing picks the newest
    metadata file; safe here because each table has a single writer (ADR-003).
    """
    local_prefix = "file:///"
    path = table_dir.removeprefix(local_prefix) if table_dir.startswith(local_prefix) else table_dir
    con = duckdb.connect()
    con.execute("install iceberg; load iceberg; set unsafe_enable_version_guessing = true;")
    query = "select count(*) from iceberg_scan(?, allow_moved_paths := true)"
    return con.execute(query, [path]).fetchone()[0]


def spike_pyiceberg(warehouse: str, catalog_db: Path) -> None:
    from pyiceberg.catalog.sql import SqlCatalog

    catalog = SqlCatalog(
        "spike",
        uri=f"sqlite:///{catalog_db.as_posix()}",
        warehouse=warehouse,
        # PyArrow FileIO turns file:///C:/... into /C:/... on Windows; fsspec handles both
        # local paths and gs:// the same way.
        **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
    )
    catalog.create_namespace_if_not_exists("bronze")
    data = batch()
    table = catalog.create_table_if_not_exists(
        "bronze.pump_price", schema=data.schema, properties={"format-version": "2"}
    )
    # Identifier fields drive upsert matching; they must be required columns.
    with table.update_schema() as update:
        update.set_identifier_fields("price_date", "product")
    table = catalog.load_table("bronze.pump_price")

    for run in (1, 2):
        result = table.upsert(data)
        table = catalog.load_table("bronze.pump_price")
        rows = duckdb_count(table.metadata_location)
        print(
            f"A run {run}: inserted={result.rows_inserted} updated={result.rows_updated} "
            f"duckdb_rows={rows}"
        )
    assert rows == len(ROWS), "pyiceberg upsert duplicated rows"


def spike_dlt(warehouse: str, pipelines_dir: Path) -> None:
    import dlt

    @dlt.resource(
        name="pump_price",
        primary_key=("price_date", "product"),
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
    )
    def pump_price():
        yield ROWS

    pipeline = dlt.pipeline(
        pipeline_name="spike_dlt_iceberg",
        destination=dlt.destinations.filesystem(bucket_url=warehouse),
        dataset_name="bronze_dlt",
        pipelines_dir=str(pipelines_dir),
    )
    table_dir = f"{warehouse.rstrip('/')}/bronze_dlt/pump_price"
    for run in (1, 2):
        pipeline.run(pump_price())
        rows = duckdb_count_table_dir(table_dir)
        print(f"B run {run}: duckdb_rows={rows}")
    assert rows == len(ROWS), "dlt iceberg merge duplicated rows"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", help="Defaults to a temporary local directory")
    args = parser.parse_args()

    work = Path(tempfile.mkdtemp(prefix="iceberg_spike_"))
    warehouse = args.warehouse or (work / "warehouse").as_uri()
    print(f"warehouse: {warehouse}")
    try:
        spike_pyiceberg(warehouse, work / "catalog.db")
        spike_dlt(warehouse, work / "dlt")
        print("ok: both paths idempotent and readable")
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
