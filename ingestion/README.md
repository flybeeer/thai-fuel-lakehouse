# ingestion

dlt sources that load raw source data into bronze Iceberg tables (ADR-004: no catalog service).

| Module | Table | Key | Run |
| --- | --- | --- | --- |
| `brent.py` | `bronze/brent_daily` | `symbol`, `trade_date` | `uv run python -m ingestion.brent --period 1mo` |
| `bot_fx.py` | `bronze/bot_fx_daily` | `rate_date` | `uv run python -m ingestion.bot_fx --days 30` (backfill: `--start 2020-01-01`) |

Shared pieces:

- `contracts.py`: field and not-null checks every source runs before transforming; a change in a
  source's shape raises `SchemaChangedError` and nothing is written.
- `lake.py`: warehouse root (`LAKEHOUSE_WAREHOUSE`, else `gs://$LAKEHOUSE_BUCKET`), the bronze dlt
  pipeline, and `read_table_dir` to read a table back with DuckDB `iceberg_scan`.

Every resource uses `merge` with the `upsert` strategy on its natural key, so re-running a load
replaces rows instead of duplicating them. Each source has a contract test on its recorded
fixture in `tests/fixtures/` and a load-twice test against a local warehouse.
