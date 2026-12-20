# ADR-016: EPPO prices from its open data catalog instead of the workbook

Status: Accepted. Supersedes ADR-005. ADR-017 deletes the October and November 2026 rows left from the
workbook.

## Context

ADR-005 loaded EPPO's Bangkok retail prices from `P09.xls`, downloaded by hand, because
eppo.go.th refuses scripts. ADR-015 then found that EPPO's website policy forbids derived works
without permission, while EPPO lists the same prices on data.go.th (`dataset_11_58`,
"ราคาขายปลีกน้ำมันสำเร็จรูป") under the DGA Open Government License, which allows copying,
publishing and combining the data if the source and its owner are named.

Checked on 2026-12-17:

- **Same data.** The dataset's CSV and `P09.xls` agree on 10,434 values (19 products × min,
  weighted average and max, January 2003 to September 2026), with no month or product missing on
  either side. Nine values differ: the weighted average of `diesel_premium` from January to
  September 2026. In the workbook that average lies below the month's minimum, which cannot be;
  the CSV's lies between minimum and maximum. The workbook is wrong there, as it is for October
  and November.
- **Behind.** The CSV runs two to three months behind: on 2026-12-17 it ended with September,
  added on 2026-12-04. The workbook already had November.
- **Reachable.** data.go.th answers GitHub's runners with HTTP 403. The file itself is served by
  EPPO's own CKAN catalog, `catalog.eppo.go.th`, whose API and download both answer runners.
  The catalog shows the same licence label as data.go.th, "Open Data Common"; data.go.th's
  terms for its datasets are the DGA Open Government License.
  It is the channel EPPO provides for machine access, which the website policy's ban on scripts
  leaves open.
- **Layout.** One row per month, product and statistic: `Year, Month, Product, Price, Value,
  UNIT`. "LPG AUTOMOBILE" comes twice, per kilogram and per litre.

## Decision

- **Load the CSV every day in the `daily` job.** `ingestion/eppo.py` asks the catalog's
  `package_show` for the dataset's CSV, downloads it and upserts every month into the same table,
  `bronze/eppo_retail_price_monthly`, keyed on (price_month, product_code). A daily 550 KB download
  picks up a new month, or a correction, the day it appears.
- **Contract.** The header, every product name and its unit, and the three statistics are fixed;
  anything new stops the load. Autogas per litre is skipped, so each product keeps one unit.
- **Freshness by the newest month**, not the load time, which is now refreshed daily: warn after
  130 days and fail after 180, counted from the first day of the newest month.
- **Credit.** The dashboard footer names EPPO, data.go.th and the DGA Open Government License.
- **Drop the workbook code.** The parser, its fixture and the `--file` option are removed.

## Consequences

- No hand download each month, and the dashboard's EPPO data is under an open licence.
- The latest month on the site is two to three months old instead of one.
- October and November 2026 stay in bronze from the workbook, with the wrong `diesel_premium`
  averages, until the CSV covers them and the upsert replaces them. Their `source_file` says
  `P09.xls`.
- The `min <= wavg <= max` test still warns: 22 rows break it in EPPO's own data, down from 34.
- The catalog is one more site the `daily` job depends on. It answered 522 on 2026-12-19 and
  2026-12-20, which failed both runs and held back silver and gold. Since then a network error or
  a 5xx answer skips the EPPO load with a warning; the freshness check catches a long outage.
