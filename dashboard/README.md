# dashboard

Static site on the project's metrics, built with Observable Framework (ADR-011). It needs
Node 20 or later.

```powershell
uv run python -m transform.build --no-publish    # build gold from the warehouse
uv run python -m semantic.export                 # write src/data/ from the metrics
npm --prefix dashboard ci
npm --prefix dashboard run dev                   # preview on http://127.0.0.1:3000
npm --prefix dashboard run build                 # static site in dashboard/dist
```

Without cloud access, use the recorded test data instead of the first two commands. It covers
only a few months, so the charts look sparse:

```powershell
uv run python -m scripts.sample_dashboard_data
```

| Path | Contents |
| --- | --- |
| `src/index.md` | Monthly retail price and crude cost per product since 2003 |
| `src/metrics.md` | Metric definitions, from the semantic layer |
| `src/components/` | Charts and number formats |
| `src/data/` | Exported files, git-ignored |

`.github/workflows/dashboard.yml` builds the site after each `daily` run and deploys it to GitHub
Pages (ADR-013).

Bangchak's pump prices stay in the lakehouse but are not on the site: Bangchak's terms allow
personal, non-commercial use only (ADR-015). The deploy workflow exports with
`--exclude pump_daily`, so the file is not built or uploaded.

Pages only show metrics. To add or change a calculation, edit `dbt/models/semantic`.
Observable Framework sends usage data unless `OBSERVABLE_TELEMETRY_DISABLE=true` is set.
