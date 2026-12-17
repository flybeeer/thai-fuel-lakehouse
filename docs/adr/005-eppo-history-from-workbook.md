# ADR-005: EPPO price history from a hand-downloaded workbook, monthly grain

Status: Superseded by ADR-016.

## Context

Bangchak gives daily pump prices from the day we start fetching. History before that comes from EPPO (Energy Policy and Planning Office). Checked on 2026-12-13:

- EPPO publishes "Retail Price of Petroleum Products in Bangkok" as a legacy `.xls` (`P09.xls`, sheet titled TABLE 9), January 2003 to the latest month. Each month has three rows: minimum, weighted average and maximum, per product column. Year summary rows sit between the months and contain `#DIV/0!` cells.
- eppo.go.th answers scripted requests with HTTP 403. A browser download works.
- EPPO also offers a REST API, but only after a request form and approval.

## Decision

- Load EPPO history from the workbook, downloaded by hand into `data/eppo/` (git-ignored), with `python -m ingestion.eppo --file ...`. We do not imitate a browser to get past the 403.
- Keep EPPO's monthly grain in bronze (`bronze/eppo_retail_price_monthly`, key `price_month, product_code`) with min, weighted average and max. Silver joins it to daily Bangchak data at month level; it does not pretend to have daily history.
- The column headers are part of the contract: product codes are mapped by column index and the load fails if a header moves or changes. Product codes follow the fuel blend, because EPPO renamed the diesel columns on 2020-10-01 (sheet footnote).
- Tests run on a 48-row cut of the real sheet (`tests/fixtures/eppo_p09_sample.json`, made by `scripts/make_eppo_fixture.py`).

## Consequences

- The backfill is a manual step, repeated only when we want newer EPPO months; daily freshness comes from Bangchak.
- Bangkok retail prices only; other provinces and wholesale prices are other EPPO tables, not loaded.
- One unlabelled column (values around 8 to 14 THB, probably NGV per kg) is not loaded until its meaning is confirmed.
- If the workflow needs automated refreshes later, request EPPO API access and supersede this ADR.
