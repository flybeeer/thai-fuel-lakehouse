# ADR-006: dbt on a throwaway DuckDB file, published to Iceberg after tests pass

Status: Accepted.

## Context

ADR-001 keeps bronze, silver and gold as Iceberg in GCS, and ADR-003 picks dbt on DuckDB to
build silver and gold. ADR-004 has no catalog service. Checked on 2026-12-13 with DuckDB
2.0.1 and dbt-duckdb 1.11:

- DuckDB reads catalog-less Iceberg (`iceberg_scan`) but writes it only through
  `COPY ... (FORMAT ICEBERG)`, which creates a new table and refuses to replace an existing
  one. Writing into an existing table needs an attached catalog.
- dlt's `filesystem` destination replaces a catalog-less Iceberg table with a new snapshot,
  the same writer bronze already uses.
- dbt-duckdb's `external` materialization can hand each model to a plugin, but it does so as
  soon as the model is built, before its tests run.
- The roadmap asks for SCD2 history of Bangchak prices. A dbt snapshot keeps that history in
  the dbt database, which would then have to be carried between laptop and CI runs.

## Decision

Write-audit-publish:

1. **Write.** `python -m transform.build` runs `dbt build` against a new DuckDB file each run.
   Sources read bronze with `iceberg_scan`; models materialize as DuckDB tables with
   enforced contracts.
2. **Audit.** dbt tests run in the same build. Any error stops the run.
3. **Publish.** Only after a clean build, `transform.publish` copies every model marked
   `meta.publish: iceberg` to `<warehouse>/<schema>/<model>` with dlt
   (`write_disposition="replace"`, `table_format="iceberg"`).

SCD2 is derived, not snapshotted: `silver.bangchak_pump_price_history` rebuilds price intervals
from the daily snapshots that bronze already keeps (gaps and islands over `price_today`).

## Consequences

- Bronze is the only state. Silver and gold can be rebuilt at any time, the DuckDB file can be
  deleted, and CI needs nothing from earlier runs.
- A failed test leaves the published tables untouched (`tests/test_silver.py`). Readers never
  see data that failed its contract.
- Every publish replaces whole tables. That is cheap at this size (thousands of rows) and
  each replace is a new Iceberg snapshot, so earlier versions stay readable until expired.
  Revisit with incremental models if a table grows past a few million rows.
- SCD2 `valid_from` is the first fetch day that showed a price, so its precision is the fetch
  schedule. Bangchak's "yesterday" price is the price before the last announcement, not the
  previous day's price, so it is not used to backdate changes.
- dbt runs in a subprocess: dbt-duckdb keeps its DuckDB connection for the life of the
  process, which would stop the publish step from opening the file.
- dbt-core is pinned below 1.12, whose new parser package downloads a binary from GitHub at
  install time and fails certificate checks on the dev machine. Revisit when upgrading.
- EPPO's own numbers break min ≤ weighted average ≤ max in 33 of 3,500 rows (checked
  2026-12-13). That test warns instead of failing, and silver keeps the published numbers.
