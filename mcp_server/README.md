# mcp_server

Lets an AI assistant ask questions on gold, read-only (ADR-012). It runs on your machine over
stdio, with your own Google login.

| Tool | What it does |
| --- | --- |
| `list_metrics` | Metrics, their definitions, and what each can be grouped by |
| `query_metrics` | Metrics by product, month and so on, with dates, filters and sorting |
| `list_tables` | Tables and columns `run_sql` can read |
| `run_sql` | One DuckDB SELECT on those tables |

## Connect Claude Code

```powershell
claude mcp add thai-fuel -- uv run --directory C:\path\to\thai-fuel-lakehouse python -m mcp_server
```

It reads the tables the daily job published, so `.env` and Google credentials must be set up. To
use the last local dbt build instead, add `--local-build` at the end.

Then ask, for example: *How much of the diesel price was crude oil in each of the last six
months?*

## Change what is visible

Edit the model's YAML in `dbt/models`:

```yaml
  - name: fct_pump_price_daily
    config: {meta: {mcp: true}}                        # serve this model
    columns:
      - name: price_date
        config: {meta: {classification: public}}       # only public columns are served
```

| Classification | Meaning |
| --- | --- |
| `public` | Published by its source or computed from such data; served |
| `internal` | Load bookkeeping: fetch times, file names, event ids |
| `restricted` | Identifies a ship, or is free text typed on board |

`tests/test_mcp_server.py` lists the served tables, so exposing another one shows up in review.

## Audit log

One JSON object per call in `logs/mcp_audit.jsonl` (git-ignored; `MCP_AUDIT_LOG` moves it). To see
the latest refusals:

```powershell
Get-Content logs\mcp_audit.jsonl | ConvertFrom-Json | Where-Object status -ne ok | Select-Object -Last 10 at, tool, error
```
