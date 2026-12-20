# ADR-018: Bangchak's daily prices on the dashboard's front page

Status: Accepted. Changes the page layout of ADR-011 and raises the risk recorded in ADR-015.

## Context

The front page showed EPPO's monthly Bangkok averages since 2003. EPPO's open data file runs two
to three months behind (ADR-016, ADR-017), so on 2026-12-20 the front page led with September
2026. Bangchak's prices are collected every day, but they only had their own page, `pump`.

The owner chose to put Bangchak's daily prices on the whole front page, over two narrower options:
only the headline tiles from Bangchak, or making the `pump` page the home page unchanged.

## Decision

- **Front page (`index.md`): Bangchak, every day.** Tiles for the selected product (today's
  price, change since collection began, crude share, Brent this month), bars for every product on
  the latest day, a daily chart of price and crude cost, and a table of every day. It reads the
  existing `pump_daily` saved query; crude cost is the price minus
  `pump_margin_over_crude_thb_per_litre`, so no metric changes.
- **EPPO moves to `history.md`, "Monthly history"**, unchanged apart from its title. The front page
  links to it.
- **The `pump` page is removed**; its content is on the front page.
- `priceVersusCrude` takes its field names, date format and tick interval, so both pages use it.

## Consequences

- The site opens with current prices instead of a month two to three months old.
- Bangchak's history starts on 2026-12-13 and cannot be backfilled, so the front page's chart is
  short and flat until prices change; the long view is one click away.
- Bangchak's terms allow personal, non-commercial use only, and its answer to the permission
  request of 2026-12-18 is pending (ADR-015). The site now depends on Bangchak for its front page.
  If Bangchak asks for removal, the front page must go back to EPPO: make `history.md` the
  `index.md` again, drop the Bangchak page, and stop exporting `pump_daily` in `dashboard.yml`.
  Closed PR #18 no longer applies as it is, because it removes `pump.md`.
- Links to `/pump` stop working.
