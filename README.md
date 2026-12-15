# thai-fuel-lakehouse

End-to-end open lakehouse for Thai fuel prices: dlt, Kafka, Iceberg on GCS, dbt + DuckDB, Dagster, and a governed MCP server.

> Status: **week 9 of 10**. Pipelines, models, metrics, the dashboard and the MCP server run; polish comes next.

## What it does

- **Batch:** daily pump prices (Bangchak), USD/THB (Bank of Thailand), Brent, and historical price structure (EPPO) land in a bronze layer via dlt.
- **Stream:** 5-minute market ticks, pump price-change events, and AIS tanker positions (Kystverket, Norway) flow through Kafka into the same lakehouse.
- **Transform:** dbt + DuckDB build silver and gold (medallion, SCD2 snapshots, model contracts) on Apache Iceberg in GCS.
- **Serve:** MetricFlow metrics, an Observable Framework dashboard, a LINE alert that subscribes to price-change events, and a read-only MCP server with an allowlist and audit log so AI assistants query governed data.

## Repository layout

| Path | Contents | Week |
| --- | --- | --- |
| `ingestion/` | dlt sources and pipelines (batch) | 2 |
| `dbt/` | dbt project: silver, gold, snapshots, tests | 3–4 |
| `orchestration/` | Dagster assets, schedules, sensors | 5 |
| `streaming/` | Kafka producers, AIS bridge, micro-batch consumer | 6–7 |
| `semantic/` | Exports the metrics defined in `dbt/models/semantic` | 8 |
| `dashboard/` | Static dashboard on the exported metrics | 8 |
| `mcp_server/` | Read-only MCP server: allowlist, classification, audit log | 9 |
| `infra/terraform/` | GCS bucket and service account | 1 |
| `docs/adr/` | Architecture decision records | 1+ |
| `scripts/` | One-off utilities (source spike) | 1 |
| `tests/` | Unit tests and recorded fixtures | 1+ |

## Quickstart

Requires [uv](https://docs.astral.sh/uv/) and Python 3.11+.

```bash
uv sync                      # create .venv with dev tools
uv run pre-commit install    # ruff, sqlfluff, secret checks on every commit
cp .env.example .env         # fill in local values; .env is git-ignored
uv run pytest
```

Infrastructure: see [`infra/terraform/README.md`](infra/terraform/README.md).

## Cost guardrails

- GCP resources live in `us-central1`, where Cloud Storage and e2-micro fall under the Always Free tier.
- A monthly budget alert (about USD 5) is set on the GCP project.
- Kafka uses the Aiven free tier (created in week 6).

## Decisions

See [`docs/adr/`](docs/adr/).
