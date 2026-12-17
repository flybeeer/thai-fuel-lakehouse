# ADR-013: The dashboard on GitHub Pages, rebuilt after each daily run

Status: Accepted.

## Context

ADR-011 left hosting open because GitHub Pages needs a public repository or a paid plan. The
repository has been public since 2026-12-17, so Pages and its runners are free. Limits checked that
day: 1 GB per site, 100 GB of traffic a month; the site is 1.1 MB.

## Decision

- **Own workflow** (`dashboard.yml`), started by a successful `daily` run, by changes to the site or
  the models on `main`, or by hand. A broken page cannot fail the data load.
- **It builds the models again** from bronze instead of taking files from the daily run. That costs
  about 80 seconds and some extra reads, and keeps the daily job free of dashboard code. A failed
  dbt test stops the deployment, and the last good site stays online.
- **Three jobs, separate rights.** Only `metrics` can sign in to Google Cloud, and it runs no npm
  code. `site` runs npm without credentials: Observable Framework also downloads chart libraries
  that `package-lock.json` does not pin. `deploy` may only write to Pages.

## Consequences

- The site is at most a day old. If `daily` fails, it keeps showing the previous data.
- The exported metrics are public: as files on the site, and for a day as a workflow artifact.

## Data on the site

Brent came from Yahoo Finance, which forbids redistribution, until ADR-014 replaced it with the
US EIA, which allows it with credit. The terms of EPPO, the Bank of Thailand and Bangchak have not
been checked for republishing; their figures are public prices and rates, and the footer names
each source. Check those terms before the site is promoted.
