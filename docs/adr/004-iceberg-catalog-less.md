# ADR-004: Iceberg without a catalog service (dlt-managed tables, DuckDB directory scans)

Status: Accepted. Verified on GCS on 2026-12-13.

## Context

ADR-001 chose Iceberg and left the catalog open. Writers (dlt batch loads, the Kafka consumer) run on a laptop and in GitHub Actions; readers are DuckDB/dbt and later the MCP server. Every option must stay on free tiers and avoid long-lived credentials.

The week-2 spike (`scripts/spike_iceberg.py`, local warehouse, Windows) compared:

- **A. PyIceberg `SqlCatalog` on SQLite + `table.upsert`.** Works: second run inserted 0 rows, DuckDB reads 3. But the SQLite file must be shared between the laptop and CI; keeping it in GCS means download, write, upload, with no locking.
- **B. dlt `filesystem` destination, `table_format="iceberg"`, merge/upsert.** Works: second run leaves 3 rows. dlt keeps the table state in the Iceberg metadata files themselves; no catalog to host.
- Not tried: BigLake metastore (REST catalog) and Postgres-backed SqlCatalog. Both add a service, credentials and a billing surface for no gain at this volume.

## Decision

Use option B. The Iceberg metadata in `gs://thai-fuel-lakehouse-data/<layer>/<table>/metadata/` is the source of truth. DuckDB reads a table with:

```sql
set unsafe_enable_version_guessing = true;
select * from iceberg_scan('<table dir>', allow_moved_paths := true);
```

## Consequences

- No catalog service, nothing extra to secure or pay for. Tables stay standard Iceberg, so a catalog can be added later with `register_table` without rewriting data.
- Version guessing picks the newest metadata file, which is only safe with one writer per table. This matches ADR-003; the orchestrator must keep enforcing it.
- On Windows, dlt writes `file://C:/...` URIs into local metadata; `allow_moved_paths` works around it. Not an issue on `gs://`.
- dlt's own `sql_client` views fail on local Windows warehouses for the same reason; read through DuckDB directly.
- DuckDB reads GCS with a bearer-token secret built from Application Default Credentials (`ingestion.lake.duckdb_for`). Its `credential_chain` provider only reads AWS credentials and fails without `~/.aws/config`, and HMAC keys are ruled out (no long-lived keys). The token lasts about an hour, so each job opens its own connection.

## Verification on GCS (2026-12-13)

Run as the `lakehouse-pipeline` service account through `gcloud auth application-default login --impersonate-service-account`, DuckDB 2.0.1, dlt 1.33:

- `python -m scripts.spike_iceberg --warehouse gs://thai-fuel-lakehouse-data/spike`: both paths write with impersonated ADC and keep 3 rows after the second run; DuckDB reads both.
- `python -m ingestion.brent` twice into `gs://thai-fuel-lakehouse-data/bronze/brent_daily`: 20 rows for 20 trading days. Yahoo had revised the 2026-12-11 close between the morning fixture (84.77) and the load (83.04), which the upsert picked up.
