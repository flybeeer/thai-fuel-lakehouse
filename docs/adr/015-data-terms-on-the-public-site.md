# ADR-015: Bangchak's pump prices stay off the public site

Status: Accepted. Completes the "Data on the site" section of ADR-013.

## Context

ADR-013 put the dashboard on GitHub Pages without checking the reuse terms of three sources. They
were read on 2026-12-17:

- **Bangchak**, [terms and conditions](https://www.bangchak.co.th/en/terms-and-conditions):
  "All copyrights on this site is reserved by Bangchak Corporation Plc (BCP)." Extracts may be
  printed, downloaded and passed on "for non-commercial and personal use only", and no part may be
  "incorporated in any other work", which includes posting it on another site. A public dashboard
  is not personal use, and a chart of the prices is another work.
- **EPPO**, [website policy](https://www.eppo.go.th/wp-content/uploads/2026/04/Website-Policy-EPPO.pdf):
  clause 2.2 forbids derived works without the owner's permission, and clause 3.3 forbids access by
  script. `P09.xls` is downloaded by hand (ADR-005). EPPO also publishes Bangkok retail prices on
  [data.go.th](https://data.go.th/dataset/dataset_11_58) under the
  [DGA Open Government License](https://data.go.th/pages/dga-open-government-license), which lets
  anyone copy, publish and distribute the data, alone or combined with other data, if they name the
  source and the agency that owns it and do not change its meaning.
- **Bank of Thailand**, [website terms](https://www.bot.or.th/en/terms-and-condition.html) and
  [API terms](https://portal.api.bot.or.th/terms): a general permission to use, download and copy
  the data; no limit to non-commercial use, no attribution rule. The API terms forbid interfering
  with the service.

## Decision

- **Leave Bangchak's pump prices off the site.** The `pump` page is removed. `dashboard.yml` runs
  `semantic.export --exclude pump_daily`, so the file is neither built nor kept in the workflow's
  artifact, which anyone can download from a public repository. A step fails the deployment if the
  built site holds a Bangchak column.
- **Keep the data in the lakehouse.** Bronze, silver and gold still hold Bangchak's prices, and the
  LINE alert still sends price changes to the project's own channel.
- **Keep EPPO and the Bank of Thailand on the site**, with the sources in the footer. The EPPO
  series on the site is the one EPPO also publishes under the DGA licence; whether the
  data.go.th file matches `P09.xls` exactly has not been checked.

## Consequences

- The site answers its question with EPPO's monthly prices only; the latest daily price per
  product is gone.
- The pump page can come back with Bangchak's written permission. Remove `--exclude pump_daily` and
  the check in `dashboard.yml`, then restore `dashboard/src/pump.md` from git history.
- Still open: the repository holds `tests/fixtures/bangchak_redacted.json`, a recorded API answer
  with real prices; the MCP server can query `gold.fct_pump_price_daily`, but runs only on the
  owner's machine.
