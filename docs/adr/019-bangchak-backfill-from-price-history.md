# ADR-019: Bangchak prices before collection, from its price history page

Status: Accepted. Adds history to the Bangchak source; the terms in ADR-015 apply unchanged.

## Context

Bangchak's API serves only today's prices, so `bronze/bangchak_price_snapshot` started on
2026-12-13 and the front page (ADR-018) showed eight days.

Bangchak publishes every price change on its price history page,
https://www.bangchak.co.th/th/oilprice/historical: one row per change date with all products,
a year at a time back to 2017. The page is built for people. A script got the 2026 page once;
the next requests, for other years, got a bot-protection CAPTCHA, so it is not scraped.

The owner's LINE notifier, `thai-gas-price-notify` (private), records Bangchak's `PriceToday`
once a day in `history.json`:

- From 2026-06-19 its runs recorded each day themselves.
- On 2026-07-05 it was filled back to 2025-12-24 from the price history page, carrying each price
  forward to the next change.
- The file keeps 120 days, but its 1,799 commits still hold every day it ever had: 361 days,
  with 2026-08-27 missing (no price changed that day).
- Twelve days were written twice: a run just after midnight could record the old price before a
  change took effect, and a later run corrected it. The last write is the right one.

Checked on 2026-12-20: carrying the page's 62 changes of 2026 forward to every day matched all
2,674 prices the notifier holds from 2026-01-09, both the filled days (1,202) and the recorded
ones (1,472). It also matched this lakehouse's 64 prices from 2026-12-13 to 2026-12-20. The page
for 2025 could not be fetched, so 2025-12-24 to 2026-01-08 is unchecked.

## Decision

- **Load 2026-01-09 to 2026-12-12 from the notifier's git history, once.**
  `scripts/backfill_bangchak.py` reads every commit of `history.json` in a local clone, keeps the
  last value written for each day, drops the world market prices the notifier stores beside
  them, and upserts one row per day and product into `bronze/bangchak_price_snapshot`.
- **Same table, marked.** A new nullable column `backfill_source` names the page and the
  notifier commit; it is null on fetched rows. `price_yesterday_thb`, `price_tomorrow_thb`,
  `announced_at_utc` and `oil_price_id` are null, because the notifier did not keep them, and
  `fetched_at_utc` is the commit time. Silver and gold need no change: the rows look like daily
  fetches, and a price that runs on into the first fetch stays one interval.
- **The range ends on 2026-12-12**, the day before the first fetch, so a fetched row is never
  overwritten. 2025 is left out until it can be checked.
- **The notifier's data is not committed here.** The repository is private and the prices are
  Bangchak's; tests build a small git repository of their own.

## Consequences

- The front page shows Bangchak's prices from 9 January 2026: 2,610 more rows in bronze.
- For days before 2026-06-19, `last_seen_on` in silver is the change date, not a day someone
  looked: the page lists changes only.
- Years before 2026 need the owner to save each year's page from a browser; a later ADR would
  load them.
- If Bangchak refuses permission (ADR-015), these rows go with the rest of its prices: delete
  the rows whose `backfill_source` is set, or the whole table.
