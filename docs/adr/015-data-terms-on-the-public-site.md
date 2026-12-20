# ADR-015: Reuse terms of the sources on the public site

Status: Accepted. Completes the "Data on the site" section of ADR-013. ADR-018 moves Bangchak's
prices from the `pump` page to the front page, which changes how they would be taken down.

## Context

ADR-013 put the dashboard on GitHub Pages without checking the reuse terms of three sources. They
were read on 2026-12-17:

- **Bangchak**, [terms and conditions](https://www.bangchak.co.th/en/terms-and-conditions):
  "All copyrights on this site is reserved by Bangchak Corporation Plc (BCP)." Extracts may be
  printed, downloaded and passed on "for non-commercial and personal use only", and no part may be
  "incorporated in any other work", which includes posting it on another site. Read as written,
  the `pump` page goes beyond that: it is public, and its chart is another work. Bangchak's oil
  price page also offers a widget for other sites to embed.
- **EPPO**, [website policy](https://www.eppo.go.th/wp-content/uploads/2026/04/Website-Policy-EPPO.pdf):
  clause 2.2 forbids derived works without the owner's permission, and clause 3.3 forbids access by
  script. `P09.xls` was downloaded by hand (ADR-005). EPPO also publishes Bangkok retail prices on
  [data.go.th](https://data.go.th/dataset/dataset_11_58) under the
  [DGA Open Government License](https://data.go.th/pages/dga-open-government-license), which lets
  anyone copy, publish and distribute the data, alone or combined with other data, if they name the
  source and the agency that owns it and do not change its meaning.
- **Bank of Thailand**, [website terms](https://www.bot.or.th/en/terms-and-condition.html) and
  [API terms](https://portal.api.bot.or.th/terms): a general permission to use, download and copy
  the data; no limit to non-commercial use, no attribution rule. The API terms forbid interfering
  with the service.
- **Yahoo Finance**, read for ADR-014: "You must not redistribute information displayed on or
  provided by Yahoo Finance", and automated collection needs permission. Yahoo is not on the site,
  but Kafka's `market.ticks` still comes from it: each `stream` run, every 4 hours, takes the last
  one-minute bar of `BZ=F` (Brent futures) and `THB=X` (USD/THB) through `yfinance`, two values a
  run. The consumer writes them to `bronze/market_ticks` in the private bucket; no dbt model reads
  that table, so it reaches neither the dashboard nor the MCP server. The tests use made-up
  prices, not recorded ones.

Taking the `pump` page off the site was prepared (PR #18) and not merged.

## Decision

- **Keep the `pump` page**, with Bangchak named in the footer. The project is non-commercial, shows
  published retail prices, and sells nothing. This is the owner's choice against the terms as
  written, not a reading that the terms allow it.
- **Take it down at once if Bangchak asks**, and ask Bangchak for written permission when the site
  is promoted. Removing it takes three changes: delete `dashboard/src/pump.md` and its menu entry,
  and stop exporting the `pump_daily` saved query in `dashboard.yml`, so the prices are not kept in
  the workflow's artifact either. PR #18 holds a ready version.
- **Keep EPPO and the Bank of Thailand on the site**, with the sources in the footer. The EPPO
  series on the site is the one EPPO also publishes under the DGA licence, and ADR-016 loads it
  from there.
- **Keep Yahoo in `market.ticks`** as a streaming demo, against its terms on automated
  collection, and never publish its prices: not on the site, not through the MCP server, not as a
  fixture. EIA and the Bank of Thailand publish daily or weekly, so they cannot stand in for ticks.
  If Yahoo objects or blocks the requests, drop the topic's Yahoo producer; nothing downstream
  depends on it.

## Consequences

- The site carries a known risk from one source, recorded here rather than hidden.
- The repository also holds `tests/fixtures/bangchak_redacted.json`, a recorded API answer with
  real prices, under the same terms.
- The repository holds code that collects Yahoo prices, but none of the prices themselves.
