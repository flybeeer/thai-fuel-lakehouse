# ADR-012: A read-only MCP server that only holds what it may show

Status: Accepted.

## Context

AI assistants should answer questions on the lakehouse without seeing everything in it, and
without being able to change it. The text of a query cannot be trusted: the assistant writes it,
and may have been steered by something it read. Checked on 2026-12-15 with DuckDB 2.0.1:

- `with x as (delete ... returning *) select * from x` counts as a SELECT statement, so checking
  the statement type does not make a query read-only;
- with `enable_external_access = false` and `lock_configuration = true`, files, URLs, `attach`,
  extensions and later `set` statements are refused.

The AIS tables also hold text typed by ships' crews (name, destination). Anyone with a
transmitter can write there, so it could carry instructions to an assistant.

## Decision

- **The policy lives in dbt.** A model is served if its config has `meta.mcp: true`, and then
  only its columns classified `public`. `internal` is load bookkeeping; `restricted` identifies
  a ship or is free text from on board. Unmarked means hidden, and a test requires every silver
  and gold column to be classified.
- **Hidden data is absent, not filtered.** At start the server copies the served columns
  into an in-memory DuckDB, closes the connection that held the GCS token, and locks the new
  one. No parsing of SQL decides what is visible.
- **Reading uses a read-only token** (`devstorage.read_only`), although the service account
  itself could write.
- **Each query runs in a read-only transaction**, one SELECT at a time, with limits of 15 seconds,
  512 MB, 1,000 rows and 200,000 characters.
- **Metrics before SQL.** `query_metrics` uses the definitions of ADR-011, and the server's
  instructions send the assistant there first. `run_sql` covers the rest.
- **Every call is logged** with time, client, tool, arguments, outcome, row count and duration, as
  JSON lines in `logs/mcp_audit.jsonl`. Results are not stored. If the record cannot be written,
  the answer is withheld.
- **stdio only.** The client starts the server on the user's machine with the user's own Google
  login, so there is no port and no new credential.

## Consequences

- Data is as old as the server process. Each answer carries `data_loaded_at`; restarting the
  client's server reloads it.
- Loading takes about 20 seconds (dbt parse, then GCS from Bangkok). It starts with the server, so
  only a question asked right away has to wait; later ones are quick.
- Copying works because gold is thousands of rows. A table of many millions needs another design,
  such as views with a separate reader account.
- The log sits on the user's machine, and the user can edit it. It shows what an assistant did;
  it is not evidence against its owner. The client name is whatever the client reports.
- A shared server over HTTP would need authentication, per-user policy and central logs first.
