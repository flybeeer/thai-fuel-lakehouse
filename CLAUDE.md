# CLAUDE.md

Context for Claude Code working in this repo. Keep it current: update the **Status** section at the end of each week.

## Project

End-to-end open lakehouse for Thai fuel prices, built as a portfolio project by a senior data engineer (Azure Databricks background) to show a modern open stack and governed AI access to data. Solo project, ~6 hours/week, free tiers only.

- **Batch:** dlt loads Bangchak pump prices, BOT USD/THB, Brent (US EIA spot price, ADR-014) and EPPO monthly prices (open data catalog, ADR-016) into bronze.
- **Stream:** producers send `market.ticks` and `pump.price_changed` to Kafka (Aiven free tier); an AIS bridge sends Kystverket (Norway) tanker positions to `ais.messages`; a micro-batch consumer writes to bronze.
- **Storage:** Apache Iceberg on GCS bucket `thai-fuel-lakehouse-data` (us-central1), medallion bronze/silver/gold.
- **Transform:** dbt-core + DuckDB, SCD2 snapshots, model contracts, tests.
- **Orchestration:** Dagster assets, run in GitHub Actions, started by cron-job.org (ADR-010).
- **Serve:** MetricFlow, Observable Framework dashboard (ADR-011), LINE alert (subscribes to Kafka), read-only MCP server with allowlist + audit log.

Decisions and their reasons are in `docs/adr/`. Read the relevant ADR before changing a design choice; if you change one, write a new ADR that supersedes it.

## Commands

The dev machine is **Windows + PowerShell**. Use `uv` for everything Python.

```powershell
uv sync                                   # install deps into .venv
uv run pytest                             # tests
uv run ruff check . ; uv run ruff format .
uv run pre-commit run --all-files         # ruff, sqlfluff, terraform fmt, secret checks
uv run --extra spike python scripts\spike_sources.py [bangchak|bot_fx|brent]
uv run python -m transform.build [--no-publish] [--select ...]   # dbt build, then publish silver + gold
uv run python -m transform.build --freshness                      # dbt source freshness on bronze
uv run dagster dev -m orchestration.definitions                    # Dagster UI
uv run dagster job execute -m orchestration.definitions -j daily   # the daily run, as CI does it
uv run python -m streaming.admin ; uv run python -m streaming.produce ; uv run python -m streaming.consume
uv run python -m streaming.line_alert --dry-run                    # LINE alert: print, send nothing
uv run python -m streaming.ais_bridge --dry-run --seconds 900      # AIS bridge: print, send nothing
uv run python -m scripts.backfill_bangchak --repo <dir> [--apply]  # Bangchak 2026 history (ADR-019)
uv run python -m ingestion.offo [--all]                           # OFFO oil fund rates (ADR-020)
uv run python -m semantic.export ; npm --prefix dashboard run dev  # metrics of the last build, then the dashboard
uv run python -m mcp_server [--local-build]                        # MCP server over stdio
```

Terraform (`infra/terraform`), run by the user, never applied by Claude:

```powershell
terraform init ; terraform validate ; terraform plan
```

## Rules

### Never
- Commit `.env`, real endpoints for Bangchak, tokens, keys or fixtures that contain them. `tests/fixtures/bangchak.json` is git-ignored on purpose.
- Run `terraform apply`, create cloud resources, or change billing. Prepare the change and let the user apply it.
- Create GCP resources outside `us-central1`, `us-east1` or `us-west1` (Always Free tier). The Terraform `region` variable enforces this.
- Create service account keys. Use `gcloud auth application-default login --impersonate-service-account` locally and workload identity federation in CI.
- Create more than one Aiven free-tier Kafka service (one per organization), or more than 5 topics.

### Always
- Read secrets and endpoints from environment variables (`.env` locally, GitHub Secrets in CI). `.env.example` lists every variable with an empty value.
- Keep tests offline: use recorded fixtures in `tests/fixtures/`, never live APIs.
- Make loads idempotent: running a pipeline twice must not duplicate rows in bronze.
- Add or update tests with every change; `uv run pytest` and pre-commit must pass before a commit.
- Classify every new silver and gold column (`public`, `internal`, `restricted`); serve a model to AI assistants (`meta.mcp: true`) only on purpose (ADR-012).
- Treat the Bangchak API as unofficial and fragile: validate its schema with a contract test and fail loudly on change.

### Style
- Python 3.11+, ruff (line length 100), type hints on public functions.
- SQL: lowercase keywords, DuckDB dialect, sqlfluff-clean.
- Small functions, explicit names, no clever one-liners.
- Comments explain why, not what.

## Git workflow
- One branch per week or feature (`week2-ingestion`, `fix-bot-auth`), PR into `main`. Never push to `main` directly.
- Commit messages: imperative summary line, body with what and why.
- The repo is private now and will become public for the portfolio. Write every commit as if it were public.

## Layout

| Path | Contents |
| --- | --- |
| `ingestion/` | dlt sources and pipelines |
| `dbt/` | dbt project |
| `transform/` | dbt runner, publish to Iceberg, dbt-duckdb GCS plugin |
| `orchestration/` | Dagster definitions |
| `streaming/` | Kafka producers, AIS bridge, consumer, Avro schemas |
| `semantic/` | Runs MetricFlow's saved queries, writes files for the dashboard |
| `dashboard/` | Observable Framework site |
| `mcp_server/` | Read-only MCP server on gold |
| `infra/terraform/` | GCS bucket, service account |
| `docs/adr/` | Architecture decision records |
| `scripts/` | One-off utilities |
| `tests/` | Tests and fixtures |

## Roadmap (10 weeks)

1. Foundation: skeleton, Terraform, source spike, ADRs
2. Ingestion: Iceberg catalog spike (2 h timebox; fall back to Delta or DuckDB native and record it in ADR-001), dlt sources, EPPO backfill, idempotency test
3–4. Transform: dbt silver/gold, SCD2 snapshot, contracts, tests
5. Orchestration: Dagster assets + schedule, move LINE bot to read gold
6. Streaming: Kafka topics with Avro schemas, micro-batch consumer, DLQ, LINE alert subscribes to `pump.price_changed`
7. AIS: bridge on GCE e2-micro reading Kystverket NMEA over TCP, pyais decode, tanker + terminal filter, `dim_vessel`, `zone_event`
8. Semantic layer + dashboard (Observable Framework instead of Evidence, ADR-011)
9. MCP server + governance (allowlist, audit log, column classification)
10. Polish: README, diagram, cost table, blog post, demo video

## Status

- **Week 1 (done):** skeleton, Terraform and ADRs merged in PR #1.
- **Week 2 (done, merged in PR #2):** Iceberg catalog spike done locally. ADR-001 accepted; ADR-004 picks dlt `filesystem` + `table_format="iceberg"` with no catalog service, read by DuckDB `iceberg_scan(<dir>, allow_moved_paths := true)`. Idempotency test in `tests/test_iceberg_idempotency.py`.
- **GCP (2026-12-13):** Terraform applied (bucket, `lakehouse-pipeline` SA, IAM Credentials API, soft delete off). User has TokenCreator on the SA and ADC impersonates it. ADR-004 verified on GCS; DuckDB authenticates with an ADC bearer token (`ingestion.lake.duckdb_for`). `bronze/brent_daily` (Yahoo) was loaded in the bucket; deleted on 2026-12-17 (see Brent from EIA). `gs://thai-fuel-lakehouse-data/spike/` holds spike tables and can be deleted.
- **BOT FX (2026-12-13):** BOT API gateway (since 2025-09-17) verified: `Stat-ReferenceRate/v2/DAILY_REF_RATE/`, raw key in `Authorization`, params `start_period`/`end_period`, at most 31 days per request (undocumented), 200 calls/hour. Portal app `thai-fuel-lakehouse` holds the key; `.env` exists locally. `ingestion/bot_fx.py` loads `bronze/bot_fx_daily` in 31-day requests paced 19 s apart, one Iceberg commit per calendar year. Backfilled 2003-01-02 to 2026-12-11: 5,838 rows, one per business day (241-247 a year), no duplicates or nulls, about 1.5 h.
- **Bangchak (2026-12-13):** endpoint in `.env`. `OilList` is JSON inside a string; `PriceDif*` fields disagree with prices and are not loaded. `ingestion/bangchak.py` loads `bronze/bangchak_price_snapshot` keyed by fetch day + product (8 rows in GCS); silver must derive effective dates (SCD2). Tests use the committed URL-redacted fixture `bangchak_redacted.json`.
- **EPPO (2026-12-13):** ADR-005. `P09.xls` (Bangkok retail, monthly min/wavg/max, 2003-01 to 2026-11) downloaded by hand to `data/eppo/`; eppo.go.th returns 403 to scripts. `ingestion/eppo.py` loaded 3,500 rows into `bronze/eppo_retail_price_monthly`.
- **Done in week 2:** Brent source (`ingestion/brent.py`, `bronze/brent_daily`, upsert on `symbol, trade_date`) with contract and load-twice tests on `tests/fixtures/brent.json`; replaced by EIA in PR #15. Shared `ingestion/contracts.py` and `ingestion/lake.py` are the template for the other sources.
- **Weeks 3-4 (done, merged in PR #3):** ADR-006 write-audit-publish: `python -m transform.build` runs `dbt build` (subprocess) on a fresh DuckDB file reading bronze via `iceberg_scan`, then dlt replaces `<warehouse>/silver/<model>` as Iceberg only if every test passed. Silver: `brent_daily`, `usd_thb_daily`, `eppo_retail_price_monthly` (units from seed `products`), `bangchak_pump_price_history` (SCD2 derived from bronze snapshots, not a dbt snapshot; `last_seen_on` bounds the latest price). Contracts enforced; published to GCS on 2026-12-13. EPPO min/wavg/max order test warns (33 source rows break it). dbt-core pinned <1.12 (install-time download fails SSL). `tests/test_transform.py` runs dbt offline (~100 s).
- **Gold (2026-12-14, same branch):** `dim_product` (seeds `products` + `bangchak_products`; `gasoline_98_premium` is Bangchak-only), `fct_pump_price_daily` (day × Bangchak product, as-of USD/THB and Brent, Brent in THB/litre), `fct_retail_price_monthly` (EPPO since 2003 with monthly FX and Brent). Brent bronze backfilled with `--period max`: 4,824 days from 2007-07-30. Source freshness configured; all fresh on 2026-12-14. Published to `gs://thai-fuel-lakehouse-data/gold/`. The Bangchak-to-EPPO name mapping is a judgment call; check it against Bangchak's product pages.
- **Week 5 (done, merged in PR #4):** `orchestration/` Dagster assets: bronze Brent/BOT/Bangchak, EPPO as a non-executable spec, `dbt_build_and_publish` multi-asset (specs and lineage from `dbt parse`, reported upstream first, built in a per-run temp dir), `bronze_freshness` multi-check (dbt source freshness, fails the run on error). `.github/workflows/daily.yml` runs job `daily` at 00:00 UTC with WIF (Terraform applied 2026-12-14; repo variables and secrets set); first run 2026-12-14 succeeded, Bangchak answers from GitHub's US runners. `ci.yml` lints and runs the offline tests on Python 3.11 (`.python-version`). sqlfluff 4.6.0 in both venv and pre-commit.
- **Week 6 Kafka (done, merged in PR #5):** ADR-007. `streaming/`: topics `market.ticks`, `pump.price_changed`, `ais.messages`, `lakehouse.dlq` (4 of 5, 2 partitions); Avro schemas in `streaming/schemas/` via Karapace; stateless producers with deterministic event ids (`produce pump` from Bangchak today/tomorrow, `produce ticks` from Yahoo 1m bars); micro-batch consumer (poll until idle, upsert bronze on event_id, DLQ with headers, then commit) as Dagster asset `kafka_micro_batch`, job `stream`; `.github/workflows/stream.yml` every 4 h (Bangchak only at 19:00/23:00 Bangkok). mTLS client cert in `.kafka/` (git-ignored). Tests offline with fakes and `mock://` schema registry. Aiven service `kafka-352e499a` (Free-0, Kafka 4.3) created by hand in the Console on 2026-12-14; topics created; first real produce and consume wrote `bronze/market_ticks` on GCS. Client-certificate port differs from the SASL port; `KAFKA_BOOTSTRAP_SERVERS` is host:port only. Stream repo variables and secrets set.
- **Stream in CI (2026-12-14):** `stream` run 49267483446 on main succeeded (WIF, cert secrets, 2 ticks into `bronze/market_ticks`, 0 DLQ); the workflow now runs every 4 h. No real `pump.price_changed` yet (Bangchak announced no change).
- **LINE alert (merged in PR #6, 2026-12-15):** ADR-008. `streaming/line_alert.py` broadcasts `pump.price_changed` from its own consumer group `line-alert`, with Brent and USD/THB from gold; LINE's retry key (UUIDv5 of the event ids) removes duplicates. Dry run against real Kafka and gold works; nothing has been sent to LINE yet. The step in `stream.yml` is off until repo variable `LINE_ALERT_ENABLED` is `true`.
- **Schedules (merged in PR #8, 2026-12-15):** ADR-010. GitHub's cron never started a run (cause unknown), so cron-job.org dispatches `daily` and `stream` through the API; the `schedule:` triggers are gone and `stream` has a boolean input `announcements`. The user set up the three jobs; a test run of each succeeded on 2026-12-15. The first timed run was due at 19:00 Bangkok that day.
- **Week 7 AIS (merged in PR #7, 2026-12-15):** ADR-009. `streaming/ais.py` (decode, tanker and terminal filter) and `streaming/ais_bridge.py` (TCP to `ais.messages`), bronze/silver `ais_tanker_position`, gold `dim_vessel` and `zone_event`, seed `oil_terminals` shared by the bridge and dbt. `infra/terraform/ais_bridge/` prepares the e2-micro VM, off by default; validated, not planned or applied, and its startup script has not run on Debian. The feed 153.44.253.27:5631 was unreachable worldwide on 2026-12-15, so no live data has been seen. The empty `bronze/ais_tanker_position` was created on GCS on 2026-12-15 (`python -m streaming.consume --create-ais-table`), so `daily` can build the models.
- **Consumer fix (2026-12-15):** a batch holding the same `event_id` twice made the Iceberg upsert fail before the commit, blocking the topic for good; the consumer now keeps the last copy.
- **Aiven credentials (2026-12-15):** `avnadmin` reset after the log leak. A reset also replaces the client certificate: update `.env`, `.kafka/service.cert`, `.kafka/service.key` and the secrets `SCHEMA_REGISTRY_PASSWORD`, `KAFKA_SSL_CERT`, `KAFKA_SSL_KEY` together. `stream` run 49487745328 succeeded with the new ones.
- **Week 8 (merged in PR #9, 2026-12-15):** ADR-011. Metrics in `dbt/models/semantic` (6 semantic models, 11 metrics, 3 saved queries), `dim_date` as time spine, `semantic/export.py`, static site in `dashboard/`, CI job `dashboard` on fixtures. Evidence was dropped: its current version needs a cloud warehouse and the old one is deprecated. Hosting: ADR-013.
- **Week 9 (merged in PR #10, 2026-12-15):** ADR-012. `mcp_server/`: 4 tools over stdio (`list_metrics`, `query_metrics`, `list_tables`, `run_sql`) on an in-memory copy of 7 tables, public columns only; policy in dbt YAML meta; audit log in `logs/mcp_audit.jsonl`. Tried with a real MCP client on the last local build. Reading from GCS needs `gold/dim_date`, which the first `daily` run after PR #9 publishes; the other six tables were read from GCS.
- **Week 10 (merged in PR #11, 2026-12-15):** README rewritten with diagram, cost table and screenshot; blog draft (`docs/blog/`, parts in [brackets] are the user's to fill) and demo script (`docs/demo.md`). Git history, Actions logs and PR texts were searched for the values in `.env` and `.kafka/`: no credentials, no Bangchak endpoints. MIT License added on 2026-12-16 (code only, not the data).
- **Timed runs and MCP on GCS (2026-12-16):** the first five timed `stream` runs and the first timed `daily` run succeeded, each started within about 30 seconds. The MCP server read all seven tables from GCS; the first answer took 38 seconds.
- **Kafka addresses (merged in PR #12, 2026-12-16):** `stream.yml` reads `KAFKA_BOOTSTRAP_SERVERS` and `SCHEMA_REGISTRY_URL` from secrets, so logs mask them. A run on `main` passed with both masked; the old repo variables and the logs of the 11 earlier `stream` runs were deleted. If the address changes, update `.env` and both secrets.
- **Public (2026-12-17):** the repository is public, under MIT (PR #13).
- **Brent from EIA (merged in PR #15, 2026-12-17):** ADR-014. Yahoo forbids redistribution, so Brent now comes from EIA's public-domain workbook (RBRTE, weekly release, no key) into `bronze/brent_spot_daily`; 5,941 days from 2003-01-02. Silver `brent_daily.spot_usd_per_bbl`; gold unchanged. `daily` run 49981489797 published silver and gold with EIA prices. The old Yahoo table `bronze/brent_daily` was deleted from GCS on 2026-12-17 (bucket soft delete is off, so it cannot be restored); its dlt state in `bronze/_dlt_pipeline_state/` is left and harmless. `market.ticks` still uses Yahoo.
- **Dashboard hosting (merged in PR #14, 2026-12-17):** ADR-013. `dashboard.yml` builds the metrics from GCS (WIF), then the site without credentials, and deploys to GitHub Pages after each successful `daily` on `main`, on pushes that touch the dashboard, dbt or semantic code, and by hand. Pages source is GitHub Actions. First deployment, run 50009784413, succeeded: https://flybeeer.github.io/thai-fuel-lakehouse/ shows EIA prices. The reuse terms of EPPO, BOT and Bangchak are not checked yet (see ADR-013).
- **Data terms (merged in PR #19, 2026-12-17):** ADR-015. Bangchak's terms allow personal, non-commercial use only and forbid incorporating its content in other works; the owner keeps the `pump` page anyway, takes it down if Bangchak asks, and will ask Bangchak for permission when the site is promoted. Closed PR #18 holds the removal. EPPO's website policy forbids derived works, but EPPO publishes the same Bangkok retail prices on data.go.th under the DGA Open Government License (credit the source); BOT's terms allow use and copying.
- **EPPO from open data (merged in PR #20, 2026-12-17):** ADR-016 supersedes ADR-005. `ingestion/eppo.py` reads EPPO's CSV (`dataset_11_58`) through the CKAN API of `catalog.eppo.go.th` (data.go.th returns 403 to GitHub's runners) and upserts all months into the same bronze table in the `daily` job; contract on header, product names and units. The CSV matched `P09.xls` on 10,434 values except `diesel_premium` averages for 2026, which were wrong in the workbook. It runs 2-3 months behind (September on 2026-12-17); freshness counts from the newest month (warn 130 days, error 180). Footer credits EPPO via data.go.th under the DGA Open Government License. October and November 2026 stayed in bronze from `P09.xls`; ADR-017 deletes them. The first `daily` run with it, 50038974073, succeeded: 3,478 rows from the CSV (2003-01 to 2026-09), freshness passed on all four sources, and the min/wavg/max order test warns on 24 rows (22 from the source, plus `diesel_premium` for October and November from `P09.xls`).
- **Yahoo in `market.ticks` (2026-12-18):** kept as a streaming demo; its prices are never published (ADR-015).
- **Emails sent (2026-12-18):** the owner asked Bangchak's customer service for permission to show its pump prices on the site (ADR-015), and asked Kystverket whether the open AIS stream is still in service and open to addresses outside Norway: on 2026-12-18 it still timed out from Thailand (TCP, ping), while port 5631 to other hosts worked. Waiting for both answers; if Bangchak refuses, closed PR #18 removes the `pump` page.
- **Blog draft (merged in PR #24, 2026-12-18):** no [brackets] left; adds a section on reading the sources' terms, about 9 MB after a week, and four open items.
- **EPPO only from open data (merged in PR #26, 2026-12-18):** ADR-017. `ingestion.eppo.rows_not_from_catalog` lists, and with `apply` deletes, bronze rows whose `source_file` is not the catalog; `python -m scripts.drop_eppo_workbook_rows [--apply]`. Applied on GCS on 2026-12-18: 22 rows (`P09.xls`, 2026-10 and 2026-11) deleted; bronze holds 3,478 rows, all from the catalog, up to 2026-09. `daily` run 50246017015 passed (the order test warns on 22 rows, EPPO's own) and the dashboard redeployed; the README screenshot was retaken. README and blog quote September 2026 (39.33 baht, 61%).
- **LINE alert on (2026-12-20):** the owner created the LINE Official Account "Thai fuel price" (Messaging API, free plan: 300 messages a month) and set `LINE_CHANNEL_ACCESS_TOKEN` in `.env` and as a repo secret; `LINE_ALERT_ENABLED` is `true`. The local token answers `/v2/bot/info`; a dry run found 0 alerts. `stream` run 50605456344 ran the "Send LINE alerts" step with 0 alerts, so the secret has not reached LINE yet. Nothing has been sent.
- **Bangchak on the front page (merged in PR #29, 2026-12-20):** ADR-018, the owner's choice. `index.md` shows Bangchak's daily prices (tiles, bars for every product, daily price and crude cost, table) from `pump_daily`; EPPO's monthly page moved unchanged to `history.md` ("Monthly history"); `pump.md` is gone. If Bangchak asks for removal, the front page goes back to EPPO (ADR-018 lists the steps; closed PR #18 no longer fits). Dashboard run 50614786618 deployed it: `/` shows Bangchak's prices for 20 Dec, `/history` shows EPPO, `/pump` is 404.
- **EPPO outage (merged in PR #30, 2026-12-20):** `catalog.eppo.go.th` answered 522 (Cloudflare could not reach EPPO's server), which failed `daily` on 2026-12-19 and 2026-12-20; dbt did not run, so silver and gold on GCS stayed at 2026-12-18 and the dashboard skipped its redeploys. The EPPO asset now skips the load with a warning on a network error or a 5xx (`eppo.is_outage`); a 4xx or a schema change still fails the run. `daily` run 50617230471 took that path (the catalog still answered 522), built and published silver and gold, and the dashboard redeployed.
- **Bangchak backfill (merged in PR #31, 2026-12-20):** ADR-019. `ingestion/bangchak_backfill.py` and `python -m scripts.backfill_bangchak --repo <clone of thai-gas-price-notify> [--apply]` read every commit of the notifier's `history.json` (filled from Bangchak's price history page, which answers scripts with a CAPTCHA) and upsert 2026-01-09 to 2026-12-12 into `bronze/bangchak_price_snapshot`, 2,610 rows, marked by the new column `backfill_source`. All 2,674 notifier prices of 2026 matched the page. Loaded on GCS on 2026-12-20: bronze holds 2,610 backfilled rows (2026-01-09 to 2026-12-12) and 64 fetched (2026-12-13 to 2026-12-20), no duplicate keys. `daily` run 50622580907 passed (EPPO still 522, skipped) and dashboard run 50622761028 deployed: the front page shows 9 Jan to 20 Dec 2026 (2,682 rows in `pump_daily`). Script requests to the page's other years got a CAPTCHA; years before 2026 need pages saved from a browser.
- **Oil fund per fuel (merged in PR #34, 2026-12-20):** ADR-020, the owner's choice of rate per litre (no open source of sales volumes for totals). `ingestion/offo.py` reads OFFO's price structure XLSX files from the Government Data Catalog (`gdpublish-oil-fund-rate`, Open Data Common) into `bronze/offo_price_structure`; the `daily` job downloads only files added to the catalog after the newest in bronze (`file_added_at`), `python -m ingestion.offo --all` all of them (144 files, announced 2026-04-08 to 2026-11-27; all parse, 1,103 rows). Silver `oil_fund_rate` (seed `offo_fuels`), gold `fct_pump_price_daily` gains oil fund, excise and VAT; metrics `pump_oil_fund_thb_per_litre`, `pump_taxes_thb_per_litre`; front page bars split into crude, taxes, oil fund and the rest, plus an oil fund chart; the page names the day the rate took effect, because the catalog had no file after 2026-11-27 on 2026-12-20 while OFFO's site had (its site policy forbids scripts, so the catalog stays the source). `ingestion/outage.py` holds the shared skip-when-down check. `--all` loaded all 144 files on GCS before the merge (1,103 rows from 138 files: six effective dates have two files and the later wins). The first version picked new files by address, so `daily` run 50653281720 reloaded the six earlier files over their corrections (Gasohol 95 showed 3.86 instead of 3.43 from 2026-11-26); PR #35 picks them by catalog time instead, `--all` was run again, and `daily` run 50655929254 and dashboard run 50656141779 put 3.43 on the live site. README screenshot retaken with the split bars and the fund chart (PR #36). A new table needs its bronze load on GCS before the merge: the `dashboard` workflow builds from bronze without loading sources.
- **Next:** wait for Bangchak's answer before promoting the site; the user reviews the blog draft, removes its *Draft.* line and publishes it; wait for Kystverket's answer about the AIS feed (BarentsWatch's AIS API is the fallback, which would need a new ADR), then decide on the VM (its IPv4 address may cost about USD 3.65 a month); watch for the first `pump.price_changed` event and its LINE message (the first real use of the GitHub secret).
