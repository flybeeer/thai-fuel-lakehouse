# thai-fuel-lakehouse

How much of what Thais pay at the pump is crude oil? This project answers that from public
sources, on an open lakehouse built for free tiers: dlt, Kafka, Apache Iceberg on Google Cloud
Storage, dbt with DuckDB, Dagster, a metrics layer, a dashboard, and an MCP server that lets AI
assistants query only the data marked for them.

In September 2026, a litre of Gasohol 95 cost 39.33 baht in Bangkok on average. Crude oil was 61%
of that.

**Live dashboard: [flybeeer.github.io/thai-fuel-lakehouse](https://flybeeer.github.io/thai-fuel-lakehouse/)**,
rebuilt after every daily run.

![Dashboard front page: Bangchak's pump prices for every product split into crude, taxes, oil fund and the rest, Gasohol 95 S EVO against crude cost each day since January 2026, and its oil fund levy since April 2026](docs/images/dashboard.png)

## Architecture

```mermaid
flowchart LR
  subgraph sources [Sources]
    bangchak[Bangchak pump prices]
    bot[Bank of Thailand USD/THB]
    eia[US EIA: Brent]
    yahoo[Yahoo Finance: market ticks]
    eppo[EPPO monthly prices since 2003]
    offo[OFFO oil fund rates]
    ais[AIS ship positions, Norway]
  end

  subgraph kafka [Kafka on Aiven]
    topics[market.ticks<br/>pump.price_changed<br/>ais.messages]
    dlq[dead-letter topic]
  end

  subgraph lake [Iceberg on Cloud Storage]
    bronze[(bronze)]
    silver[(silver)]
    gold[(gold)]
  end

  bangchak & bot & eia & eppo & offo -->|dlt| bronze
  bangchak & yahoo -->|producers| topics
  ais -.->|bridge, not deployed| topics
  topics -->|micro-batch consumer| bronze
  topics -->|bad messages| dlq
  topics -.->|alert, not switched on| line[LINE]

  bronze --> dbt[dbt on DuckDB<br/>build and test]
  dbt -->|only if every test passes| silver & gold
  dbt --> metrics[Metrics<br/>MetricFlow]
  metrics --> dashboard[Dashboard<br/>Observable Framework<br/>on GitHub Pages]
  gold & silver --> mcp[MCP server<br/>allowlist and audit log]
  metrics -->|definitions| mcp
  mcp --> assistant[AI assistant]
```

Dagster defines the assets and their lineage. GitHub Actions runs the jobs with short-lived
Google credentials, and cron-job.org starts them: batch once a day, Kafka every four hours.

## Design decisions

Each has a short record in [`docs/adr/`](docs/adr/). The ones worth reading first:

| Decision | Why |
| --- | --- |
| [Iceberg without a catalog service](docs/adr/004-iceberg-catalog-less.md) | With one writer per table, there is nothing for a catalog to coordinate, pay for or keep running |
| [Write, audit, publish](docs/adr/006-dbt-write-audit-publish.md) | dbt builds in a throwaway file; published tables change only after every test passes |
| [Micro-batches from Kafka](docs/adr/007-kafka-aiven-micro-batch.md) | Nothing runs all day; deterministic event ids make replays harmless |
| [One place for metrics](docs/adr/011-semantic-layer-and-dashboard.md) | The dashboard and the MCP server share one definition of each metric |
| [An MCP server that only holds what it may show](docs/adr/012-mcp-server-governance.md) | Hidden columns are never loaded, so no query can reach them |

## Cost

Measured or estimated on 2026-12-15. The project is built to stay inside free allowances; no
monthly bill has been seen yet.

| Service | Use | Free allowance |
| --- | --- | --- |
| Cloud Storage, us-central1 | 6 MB after three days; about 3,200 object writes a month, plus listings | 5 GB; 5,000 Class A operations a month |
| GitHub Actions | about 300 minutes a month for the scheduled jobs, plus CI | USD 12 a month, about 2,000 minutes; free for public repositories |
| Kafka and Schema Registry, Aiven | 4 topics | 5 topics, 250 KiB/s; powers off when idle |
| cron-job.org | 7 calls a day | free |
| GitHub Pages | the dashboard, rebuilt after each daily run | free for public repositories |
| MCP server | runs locally | nothing to pay |
| Optional: VM for the AIS bridge | off | VM and disk free; its IPv4 address about USD 3.65 a month |

Class A operations are the closest limit, because writes and listings both count. A budget alert of
about USD 5 is set on the project.

## Try it without any account

Requires [uv](https://docs.astral.sh/uv/) and, for the dashboard, Node 20 or later. Everything
below uses recorded data in `tests/fixtures`.

```bash
uv sync
uv run pytest                                      # about five minutes
uv run python -m scripts.sample_dashboard_data     # fixtures -> dbt -> metrics
npm --prefix dashboard ci
npm --prefix dashboard run dev                     # http://127.0.0.1:3000
```

To run it on your own accounts, copy `.env.example` to `.env` and follow the READMEs of
[`infra/terraform`](infra/terraform/README.md), [`streaming`](streaming/README.md) and
[`orchestration`](orchestration/README.md).

## Repository layout

| Path | Contents |
| --- | --- |
| [`ingestion/`](ingestion/) | dlt sources with schema contracts |
| [`streaming/`](streaming/README.md) | Kafka producers, consumer, LINE alert, AIS bridge |
| [`dbt/`](dbt/README.md) | Silver and gold models, tests, metric definitions |
| [`transform/`](transform/) | Runs dbt, then publishes to Iceberg |
| [`orchestration/`](orchestration/README.md) | Dagster assets, jobs and checks |
| [`semantic/`](semantic/) | Compiles and exports the metrics |
| [`dashboard/`](dashboard/README.md) | Static dashboard |
| [`mcp_server/`](mcp_server/README.md) | Read-only MCP server |
| [`infra/terraform/`](infra/terraform/README.md) | Bucket, service account, workload identity, optional VM |
| [`docs/`](docs/) | Decision records, blog draft, demo script |

## Limits

- Bangchak's API is unofficial and keeps no history. Fetched prices start on 2026-12-13; earlier
  days back to 2026-01-09 come from Bangchak's price history page (ADR-019). A day without a run
  is lost unless that page is read again.
- "Price minus crude" mixes taxes, the oil fund, refining and retail margins. It is nobody's profit.
- The AIS feed was unreachable when the bridge was built. Decoding is tested on recorded lines, and
  the tanker tables are empty.
- The LINE alert has only run without sending.
- EPPO's open data file runs two to three months behind, so the latest month is not the last one.
- OFFO's price structure files start on 2026-04-08 and reach the data catalog late, by up to
  weeks, so the oil fund split is missing before that date, and recent days use the latest rate on
  the catalog; the page names the day that rate took effect (ADR-020).

## Data sources

EPPO (Energy Policy and Planning Office, Thailand; retail prices from its open data catalog, listed
on data.go.th under the DGA Open Government License), the Office of the Oil Fuel Fund (oil fund
rates and taxes per fuel from the Government Data Catalog, Open Data Common), Bangchak, Bank of
Thailand, and the U.S.
Energy Information Administration (Europe Brent spot price, public domain). Their reuse terms, and
why Bangchak's prices are on the dashboard although its terms allow personal use only, are in
[ADR-015](docs/adr/015-data-terms-on-the-public-site.md). Kafka's `market.ticks` takes the last
one-minute bar of Brent futures and USD/THB from Yahoo Finance every 4 hours, as a streaming demo.
Yahoo forbids redistribution, so these prices stay in the private bucket: no model reads them, and
they are not on the dashboard, served by the MCP server or kept as fixtures. The AIS bridge is
written for data under the Norwegian licence for Open Government data (NLOD) distributed by
Kystverket. The data belongs to its sources; check their
terms before reusing it.

## License

The code is under the [MIT License](LICENSE). It does not cover the data, including the recorded
samples in `tests/fixtures`.
