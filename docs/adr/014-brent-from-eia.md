# ADR-014: Brent from the US EIA instead of Yahoo Finance

Status: Accepted. Replaces the Brent source of the week 2 spike.

## Context

Brent came from Yahoo Finance (`BZ=F`, the front-month futures contract) through `yfinance`.
Before the dashboard went on a public site, its terms were checked on 2026-12-17:

- Yahoo's help page says: "You must not redistribute information displayed on or provided by
  Yahoo Finance." Its terms also require permission for automated collection.
- The US Energy Information Administration publishes a daily Europe Brent spot price (series
  RBRTE). Its reuse page says: "You may use and/or distribute any of our data", and asks for an
  acknowledgment with the publication date.
- EIA's workbook holds every price since 1987-05-20, needs no API key, and is released every
  Wednesday. Its newest price was then two days old; just before a release it is eight.

## Decision

- **Load EIA's workbook** into a new table, `bronze/brent_spot_daily`, upserted on
  (series, price_date). The daily job sends the last 45 days, which covers EIA's revisions.
  History since 2003 was loaded once, to match the exchange rate and EPPO.
- **Fail loudly when the workbook freezes.** The source freshness check only sees when we loaded,
  so the load also fails when the newest price is more than 21 days old.
- **Keep the silver table** `brent_daily`; its price column is now `spot_usd_per_bbl`. Gold
  columns are unchanged.
- **Credit EIA** in the dashboard's footer, with the month the site was built.

## Consequences

- Brent is a spot price, not a futures price. Monthly averages since 2007-08 differ by under one dollar in
  62% of months and under two in 89%, but by up to 16 dollars in tight months such as October 2026 (spot 123.93, futures
  108.34). Crude shares of the retail price moved too: Gasohol 95 in November 2026 went from 51%
  to 52%.
- Brent starts in 2003 instead of 2007, so crude cost covers the whole EPPO history.
- The newest days lack Brent until Wednesday's release. Pump price minus crude uses the latest
  price available, and is recalculated after each release because every run rebuilds gold.
- The published `silver/brent_daily` keeps the old columns, empty, because Iceberg keeps a
  table's columns when it is replaced. The old `bronze/brent_daily` is no longer read and can be
  deleted.
- Kafka's `market.ticks` still comes from Yahoo. It stays in bronze and is not on the dashboard
  or served by the MCP server, but its collection is still subject to Yahoo's terms.
