# ADR-001: Apache Iceberg as the table format

Status: Proposed. Confirm or supersede after the week-2 catalog spike (timebox: 2 hours).

## Context

Bronze, silver and gold live as files in one GCS bucket. We need ACID writes, schema evolution and time travel without running a warehouse. The author's existing experience is Delta Lake on Azure Databricks, so this project is the place to show the other open format. Several engines must read the same tables: dlt and the Kafka consumer write, DuckDB and dbt transform, the MCP server reads.

Options: Delta Lake, Apache Iceberg, plain Parquet with no table format.

## Decision

Use Apache Iceberg, written with PyIceberg and read by DuckDB's Iceberg extension.

- Iceberg is engine-neutral by design and its catalog abstraction lets readers stay simple.
- It adds breadth next to existing Delta experience instead of repeating it.
- Plain Parquet was rejected: no atomic commits, so a failed load could leave partial data visible.

## Consequences

- Iceberg needs a catalog. Candidates: PyIceberg SQL catalog (SQLite or Postgres) or a managed REST catalog on GCP (BigLake metastore). Pick in the week-2 spike.
- Fallback if the catalog is not working within the timebox: write Delta (or DuckDB native tables) for weeks 2–5 and migrate later. Record that outcome here.
- DuckDB Iceberg write support and GCS auth must be verified against current docs before relying on them.
