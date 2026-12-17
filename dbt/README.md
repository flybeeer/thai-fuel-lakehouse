# dbt

Silver and gold models on DuckDB. Run them through the wrapper, not `dbt`
directly: it points the profile at the warehouse, builds into a new DuckDB file, and publishes
to Iceberg only when every test passes (ADR-006).

```powershell
uv run python -m transform.build                  # build, test, publish
uv run python -m transform.build --no-publish     # build and test only
uv run python -m transform.build --select +usd_thb_daily
uv run python -m transform.build --freshness      # dbt source freshness on bronze
```

Each run starts from an empty DuckDB file, so a `--select` must include upstream nodes (`+`).

| Path | Contents |
| --- | --- |
| `models/bronze/` | Sources: the bronze Iceberg tables, read with `iceberg_scan` |
| `models/silver/` | Cleaned, typed tables with enforced contracts; published to `<warehouse>/silver/` |
| `models/gold/` | Facts and dimensions for dashboards and the MCP server; published to `<warehouse>/gold/` |
| `models/semantic/` | Semantic models, metrics and saved queries for MetricFlow (ADR-011) |
| `seeds/` | `products` (unit, fuel group per product_code) and `bangchak_products` (name → code) |
| `macros/` | `unique_key` and `within_range` generic tests, schema naming |
| `tests/` | Singular tests: SCD2 intervals, EPPO min/avg/max order |

## Silver tables

| Table | Grain | Notes |
| --- | --- | --- |
| `brent_daily` | trading day | USD per barrel |
| `usd_thb_daily` | Thai business day | Baht per US dollar, from 2003 |
| `eppo_retail_price_monthly` | month × product | Min / weighted average / max; `unit` is THB/litre or THB/kg |
| `bangchak_pump_price_history` | product × price interval | SCD2 `[valid_from, valid_to)` derived from daily snapshots |

## Gold tables

| Table | Grain | Notes |
| --- | --- | --- |
| `dim_date` | day | Calendar from 2003 to today; MetricFlow's time spine |
| `dim_product` | product_code | Fuel group, unit, whether EPPO and Bangchak carry it |
| `fct_pump_price_daily` | day × Bangchak product | Pump price, USD/THB and Brent as of that day, Brent in THB/litre, pump minus Brent |
| `fct_retail_price_monthly` | month × EPPO product | Retail min/avg/max since 2003 with monthly USD/THB and Brent |

Brent is converted with that trading day's BOT rate before averaging. "Pump minus Brent" covers
taxes, the oil fund, refining and retail margins together.

## Classification

Every silver and gold column has a `classification` (`public`, `internal` or `restricted`), and
models with `meta.mcp: true` are served to AI assistants. See `mcp_server/README.md`.

## Freshness

`loaded_at_field` is `fetched_at_utc`. Daily sources warn after 2 days and error after 4. EPPO is
also loaded daily but runs two to three months behind, so its freshness counts from the first day
of its newest month: warn after 130 days, error after 180 (ADR-016).

## Metrics

`models/semantic/` defines the metrics once, for the dashboard and the MCP server:

```powershell
uv run python -m semantic.export        # saved queries and definitions, for the dashboard
```

Every price metric is an unweighted average, because no source reports volumes. Group by product
when comparing periods: an average over all products shifts when one enters or leaves the market.
