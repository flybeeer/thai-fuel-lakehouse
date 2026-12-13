# dbt

Silver (and, from week 4, gold) models on DuckDB. Run them through the wrapper, not `dbt`
directly: it points the profile at the warehouse, builds into a new DuckDB file, and publishes
to Iceberg only when every test passes (ADR-006).

```powershell
uv run python -m transform.build                  # build, test, publish
uv run python -m transform.build --no-publish     # build and test only
uv run python -m transform.build --select +usd_thb_daily
```

Each run starts from an empty DuckDB file, so a `--select` must include upstream nodes (`+`).

| Path | Contents |
| --- | --- |
| `models/bronze/` | Sources: the bronze Iceberg tables, read with `iceberg_scan` |
| `models/silver/` | Cleaned, typed tables with enforced contracts; published to `<warehouse>/silver/` |
| `seeds/` | Reference data (EPPO product units) |
| `macros/` | `unique_key` and `within_range` generic tests, schema naming |
| `tests/` | Singular tests: SCD2 intervals, EPPO min/avg/max order |

## Silver tables

| Table | Grain | Notes |
| --- | --- | --- |
| `brent_daily` | trading day | USD per barrel |
| `usd_thb_daily` | Thai business day | Baht per US dollar, from 2003 |
| `eppo_retail_price_monthly` | month × product | Min / weighted average / max; `unit` is THB/litre or THB/kg |
| `bangchak_pump_price_history` | product × price interval | SCD2 `[valid_from, valid_to)` derived from daily snapshots |
