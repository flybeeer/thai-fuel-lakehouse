# ADR-003: DuckDB as the transform engine

Status: Accepted.

## Context

Data volume is small: daily prices are thousands of rows, AIS after filtering is in the low millions per month. dbt needs an engine to run models. Cost must stay near zero, and the transforms should run the same way on a laptop and in CI.

Options: BigQuery, DuckDB, Spark.

## Decision

Use DuckDB through dbt-duckdb, reading and writing Iceberg tables in GCS.

- Runs in-process: no cluster, no per-query bill, identical locally and in GitHub Actions.
- Handles this volume on one core in seconds.
- BigQuery was rejected for now: it adds per-query cost and a second storage layer, and hides the open-table-format story the project is meant to show. The free tier would cover this volume, so it remains an option for serving later.
- Spark was rejected: cluster overhead far exceeds the data size.

## Consequences

- Concurrency is single-writer; the orchestrator must not run two writers on the same table at once.
- If volume grows past one machine, the Iceberg tables can be read by BigQuery or Spark without rewriting data.
