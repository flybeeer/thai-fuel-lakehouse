# orchestration

Dagster definitions (ADR-002). One asset per Iceberg table:

| Asset | Made by | Schedule |
| --- | --- | --- |
| `bronze/brent_spot_daily`, `bronze/bot_fx_daily`, `bronze/bangchak_price_snapshot` | dlt sources in `ingestion/` | daily |
| `bronze/eppo_retail_price_monthly` | `eppo_retail_price_monthly`, EPPO's open data catalog (ADR-016) | `daily` |
| `bronze/offo_price_structure` | `offo_price_structure`, OFFO's price structure files added to the catalog since the last load (ADR-020) | `daily` |
| `silver/*`, `gold/*` | one multi-asset running `transform.build` (ADR-006) | daily, after bronze |
| `bronze/market_ticks`, `bronze/pump_price_changed` | `kafka_micro_batch`, the Kafka consumer (ADR-007) | every 4 hours (job `stream`) |

The `bronze_freshness` check runs dbt source freshness on the batch bronze tables and fails the
run when one is past its error threshold. It reads `fetched_at_utc` from the data, because each
GitHub Actions run starts with an empty Dagster instance and remembers nothing.

When EPPO's catalog or OFFO's files are down (a network error or a 5xx answer), the asset logs a warning,
leaves bronze as it was and lets the run go on; a 4xx answer or a changed file still fails it.
EPPO's freshness thresholds count from the newest month, so a long outage still fails the run.

```powershell
uv run dagster dev -m orchestration.definitions                    # UI on http://localhost:3000
uv run dagster job execute -m orchestration.definitions -j daily   # one run, as CI does
```

## Daily runs

`.github/workflows/daily.yml` runs the `daily` job when cron-job.org starts it at 07:00
Asia/Bangkok, or on demand (`gh workflow run daily.yml`). It authenticates with workload identity federation (`infra/terraform/github_actions.tf`),
which only trusts workflows of this repository on `main`. Settings in the repository:

| Kind | Name | Value |
| --- | --- | --- |
| Variable | `GCP_WORKLOAD_IDENTITY_PROVIDER` | Terraform output `workload_identity_provider` |
| Variable | `GCP_PIPELINE_SERVICE_ACCOUNT` | Terraform output `pipeline_service_account` |
| Variable | `LAKEHOUSE_BUCKET` | `thai-fuel-lakehouse-data` |
| Variable | `BOT_FX_URL` | as in `.env.example` |
| Secret | `BOT_API_KEY`, `BANGCHAK_PRICE_URL`, `BANGCHAK_REFERER`, `BANGCHAK_ORIGIN` | from `.env` |

## Schedules on cron-job.org (by hand, once)

GitHub's own cron never started a run, so cron-job.org calls GitHub's API instead (ADR-010).

1. On GitHub, create a **fine-grained personal access token**: only this repository, repository
   permission **Actions: Read and write**, nothing else, with an expiry date. Note the date:
   the runs stop when the token expires.
2. On cron-job.org, create three jobs, all in time zone `Asia/Bangkok` and with method `POST`:

| Job | Time | URL ends with | Request body |
| --- | --- | --- | --- |
| daily | 07:00 | `daily.yml/dispatches` | `{"ref":"main"}` |
| stream, ticks | 03:00, 07:00, 11:00, 15:00 | `stream.yml/dispatches` | `{"ref":"main","inputs":{"announcements":"false"}}` |
| stream, announcements | 19:00, 23:00 | `stream.yml/dispatches` | `{"ref":"main","inputs":{"announcements":"true"}}` |

   The URL starts with `https://api.github.com/repos/<owner>/<repo>/actions/workflows/`.
3. Give every job these headers:

| Header | Value |
| --- | --- |
| `Authorization` | `Bearer <token>` |
| `Accept` | `application/vnd.github+json` |
| `Content-Type` | `application/json` |
| `X-GitHub-Api-Version` | `2022-11-28` |

4. Turn on the notifications for a failed job and for a job that cron-job.org disables.
5. Use the test run, then check `gh run list --event workflow_dispatch`. A 2xx answer only means
   that GitHub accepted the request; GitHub reports a failed run itself. 401 means a bad or
   expired token, 403 or 404 a missing permission or a wrong URL.

The token stays in cron-job.org only. Never put it in this repository or in `.env`.
