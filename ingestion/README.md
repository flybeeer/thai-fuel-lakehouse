# ingestion

dlt sources that load raw source data into bronze Iceberg tables (ADR-004: no catalog service).

| Module | Table | Key | Run |
| --- | --- | --- | --- |
| `brent.py` | `bronze/brent_spot_daily` | `series`, `price_date` | `uv run python -m ingestion.brent` (backfill: `--since 2003-01-01`; ADR-014) |
| `bangchak.py` | `bronze/bangchak_price_snapshot` | `snapshot_date`, `product_name` | `uv run python -m ingestion.bangchak` (a few times a day at most) |
| `eppo.py` | `bronze/eppo_retail_price_monthly` | `price_month`, `product_code` | `uv run python -m ingestion.eppo --file data/eppo/P09.xls` (manual download, ADR-005) |
| `bot_fx.py` | `bronze/bot_fx_daily` | `rate_date` | `uv run python -m ingestion.bot_fx --days 30` (backfill: `--start 2020-01-01`) |

Shared pieces:

- `contracts.py`: field and not-null checks every source runs before transforming; a change in a
  source's shape raises `SchemaChangedError` and nothing is written.
- `lake.py`: warehouse root (`LAKEHOUSE_WAREHOUSE`, else `gs://$LAKEHOUSE_BUCKET`), the bronze dlt
  pipeline, and `read_table_dir` to read a table back with DuckDB `iceberg_scan`.

Every resource uses `merge` with the `upsert` strategy on its natural key, so re-running a load
replaces rows instead of duplicating them. Each source has a contract test on its recorded
fixture in `tests/fixtures/` and a load-twice test against a local warehouse.

Bangchak's raw fixture is git-ignored because its asset URLs can point at the unofficial host.
`scripts/spike_sources.py bangchak` also writes `bangchak_redacted.json` with every URL replaced;
that copy is committed and used by the tests.
