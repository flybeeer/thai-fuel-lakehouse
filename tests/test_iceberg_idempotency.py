"""Guards the storage choice in ADR-004: a dlt merge into Iceberg must be idempotent and
readable by DuckDB straight from the table directory, with no catalog service."""

from scripts.spike_iceberg import ROWS, duckdb_count_table_dir, spike_dlt


def test_dlt_iceberg_merge_twice_keeps_one_row_per_key(tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    spike_dlt(warehouse, tmp_path / "dlt")
    assert duckdb_count_table_dir(f"{warehouse}/bronze_dlt/pump_price") == len(ROWS)
