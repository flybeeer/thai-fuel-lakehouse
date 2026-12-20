# Architecture decision records

Each ADR is half a page: context, decision, consequences. Status is one of Proposed, Accepted, Superseded.

| ADR | Decision | Status |
| --- | --- | --- |
| [001](001-table-format-iceberg.md) | Apache Iceberg as the table format | Accepted |
| [002](002-orchestrator-dagster.md) | Dagster as the orchestrator | Accepted |
| [003](003-engine-duckdb.md) | DuckDB as the transform engine | Accepted |
| [004](004-iceberg-catalog-less.md) | Iceberg without a catalog service | Accepted |
| [005](005-eppo-history-from-workbook.md) | EPPO history from a hand-downloaded workbook, monthly grain | Superseded by [016](016-eppo-from-open-data-catalog.md) |
| [006](006-dbt-write-audit-publish.md) | dbt on a throwaway DuckDB file, published to Iceberg after tests pass | Accepted |
| [007](007-kafka-aiven-micro-batch.md) | Kafka on the Aiven free tier, Avro in Karapace, micro-batch consumer into bronze | Accepted |
| [008](008-line-alert-consumer-group.md) | LINE alert as its own consumer group, deduplicated by LINE's retry key | Accepted |
| [009](009-ais-bridge-vm.md) | AIS bridge on a small VM, filtered to tankers near terminals | Accepted |
| [010](010-cron-job-org-trigger.md) | cron-job.org starts the workflows instead of GitHub's cron | Accepted |
| [011](011-semantic-layer-and-dashboard.md) | MetricFlow for metrics, Observable Framework for the dashboard | Accepted |
| [012](012-mcp-server-governance.md) | Read-only MCP server that only holds what it may show | Accepted |
| [013](013-dashboard-on-github-pages.md) | The dashboard on GitHub Pages, rebuilt after each daily run | Accepted |
| [014](014-brent-from-eia.md) | Brent from the US EIA instead of Yahoo Finance | Accepted |
| [015](015-data-terms-on-the-public-site.md) | Reuse terms of the sources on the public site | Accepted |
| [016](016-eppo-from-open-data-catalog.md) | EPPO prices from its open data catalog instead of the workbook | Accepted |
| [017](017-eppo-only-from-the-open-data-file.md) | EPPO bronze holds only the open data file | Accepted |
| [018](018-bangchak-on-the-front-page.md) | Bangchak's daily prices on the dashboard's front page | Accepted |
| [019](019-bangchak-backfill-from-price-history.md) | Bangchak prices before collection, from its price history page | Accepted |
| [020](020-oil-fund-rates-from-offo.md) | Oil fund rates and taxes per fuel from OFFO's open price structure files | Accepted |
