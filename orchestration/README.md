# orchestration

Dagster definitions (ADR-002). One asset per Iceberg table:

| Asset | Made by | Schedule |
| --- | --- | --- |
| `bronze/brent_daily`, `bronze/bot_fx_daily`, `bronze/bangchak_price_snapshot` | dlt sources in `ingestion/` | daily |
| `bronze/eppo_retail_price_monthly` | by hand (ADR-005); Dagster only knows it exists | monthly, by hand |
| `silver/*`, `gold/*` | one multi-asset running `transform.build` (ADR-006) | daily, after bronze |
| `bronze/market_ticks`, `bronze/pump_price_changed` | `kafka_micro_batch`, the Kafka consumer (ADR-007) | every 4 hours (job `stream`) |

The `bronze_freshness` check runs dbt source freshness on all four bronze tables and fails the
run when one is past its error threshold. It reads `fetched_at_utc` from the data, because each
GitHub Actions run starts with an empty Dagster instance and remembers nothing.

```powershell
uv run dagster dev -m orchestration.definitions                    # UI on http://localhost:3000
uv run dagster job execute -m orchestration.definitions -j daily   # one run, as CI does
```

## Daily runs

`.github/workflows/daily.yml` runs the `daily` job at 07:00 Asia/Bangkok (00:00 UTC) and on
demand. It authenticates with workload identity federation (`infra/terraform/github_actions.tf`),
which only trusts workflows of this repository on `main`. Settings in the repository:

| Kind | Name | Value |
| --- | --- | --- |
| Variable | `GCP_WORKLOAD_IDENTITY_PROVIDER` | Terraform output `workload_identity_provider` |
| Variable | `GCP_PIPELINE_SERVICE_ACCOUNT` | Terraform output `pipeline_service_account` |
| Variable | `LAKEHOUSE_BUCKET` | `thai-fuel-lakehouse-data` |
| Variable | `BOT_FX_URL` | as in `.env.example` |
| Secret | `BOT_API_KEY`, `BANGCHAK_PRICE_URL`, `BANGCHAK_REFERER`, `BANGCHAK_ORIGIN` | from `.env` |
