# ADR-004: Iceberg without a catalog service (dlt-managed tables, DuckDB directory scans)

Status: Accepted, pending a repeat of the spike on GCS (`scripts/spike_iceberg.py --warehouse gs://...`).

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
- Still to verify on GCS once Terraform is applied: dlt write with impersonated ADC, and DuckDB GCS auth without HMAC keys (check current DuckDB docs for the credential-chain GCS secret).
