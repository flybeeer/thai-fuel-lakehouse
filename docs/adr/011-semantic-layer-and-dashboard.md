# ADR-011: MetricFlow for metrics, Observable Framework for the dashboard

Status: Accepted. Replaces Evidence, which the roadmap had planned for the dashboard.

## Context

Week 8 needs metric definitions that the dashboard and the MCP server (week 9) share, and a
dashboard on free tiers. Checked on 2026-12-15:

- dbt-metricflow 0.16 works with the pinned dbt-core 1.11 and DuckDB 2.0. Its `mf` command only
  reads a manifest from `dbt/target`, while the daily job builds in a temporary directory
  (ADR-006).
- Evidence has changed. The current version queries a cloud warehouse through a connector, and
  its documentation does not list local DuckDB or local files for self-hosting. The earlier
  version, a static site built from files, had its last npm release in February 2026, and its
  official template now says it is deprecated. It still built our data, with 43 known
  vulnerabilities in its packages (7 critical) and an 87 MB one-page site.
- Observable Framework 1.13.4 (ISC licence, April 2026) built the same test page at 0.7 MB, with
  6 known vulnerabilities (1 high, in the `tar` package used by the build tool).

## Decision

- **Metrics live in dbt** (`dbt/models/semantic`), next to the models they read. Averages only:
  no source reports volumes, so nothing is summed or weighted.
- **Brent and USD/THB are measured on silver.** The gold facts repeat them once per product,
  which would weight their averages by the number of products on sale.
- **MetricFlow only compiles.** `semantic.export` turns each saved query into SQL and runs it on
  a read-only connection to the DuckDB file dbt just built.
- **The dashboard is a static Observable Framework site** (`dashboard/`). It reads the exported
  CSV files and the metric definitions and does not recalculate any metric.
- **An empty export fails**, because it would give a site that builds and shows nothing.

## Consequences

- A definition changes in one place, and the site's definitions page follows.
- `dim_date` joins gold as MetricFlow's time spine.
- Charts are written in JavaScript instead of Evidence's SQL and Markdown.
- The site is as fresh as the last export. Neither the export nor the site is part of the daily
  job yet, and where to host it is undecided: GitHub Pages needs a public repository or a paid
  plan.
- Observable Framework has had no release since April 2026. The data contract is plain CSV, so
  another tool can replace it without touching the metrics.
- The export uses MetricFlow's Python classes, which are not a stable API. `uv.lock` pins them and
  `tests/test_semantic.py` checks the numbers after an upgrade.
