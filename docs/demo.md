# Demo script

Three minutes, one screen recording. Prepare everything first; loading times do not belong in the
video.

## Before recording

1. Build from the warehouse and export the metrics:
   ```powershell
   uv run python -m transform.build --no-publish
   uv run python -m semantic.export
   npm --prefix dashboard run dev
   ```
2. Connect Claude Code to the MCP server (`mcp_server/README.md`) and ask one question, so that
   the data is loaded.
3. Open these in tabs: the README, the last `daily` run on GitHub, the Dagster lineage graph
   (`uv run dagster dev -m orchestration.definitions`), the dashboard.
4. Close `.env`, the Aiven Console and cron-job.org. Turn off notifications.

## Script

| Time | Show | Say |
| --- | --- | --- |
| 0:00 | Dashboard, Gasohol 95 | When I pay for a litre of Gasohol 95, how much of it is crude oil? In November it was about half. |
| 0:20 | Change the product, hover over 2020 and 2022 | The history goes back to 2003. The blue line is the retail price, the orange line is Brent in baht. |
| 0:45 | README diagram | The sources go into Iceberg tables on Cloud Storage. There is no warehouse and no cluster, and it is built to stay inside free tiers. |
| 1:05 | Dagster lineage | Every table is an asset, so I can trace a gold table back to its source. |
| 1:20 | `daily` run: the dbt test summary | dbt builds in a temporary file. Only when every test passes are the published tables replaced. |
| 1:40 | `dbt/models/semantic/metrics.yml` | Each metric is defined once. The dashboard and the AI assistant both use this definition. |
| 1:55 | Claude Code | *How much of the diesel price was crude oil in each of the last six months?* The assistant picks the metric; it does not write its own formula. |
| 2:20 | Claude Code | *Which ships entered a terminal, by name?* It cannot answer: ship names are classified as restricted and were never loaded. |
| 2:40 | `logs/mcp_audit.jsonl` | Every call is recorded, including the refused ones. |
| 2:50 | README, design decisions | The reasons behind each choice are in the decision records. Thank you for watching. |

Update the November figure if the recording is later, and check the assistant's answers against
the dashboard before you record.
