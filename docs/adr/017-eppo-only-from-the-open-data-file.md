# ADR-017: EPPO bronze holds only the open data file

Status: Accepted. Replaces the consequence of ADR-016 on October and November 2026.

## Context

ADR-016 moved EPPO to its open data catalog but left October and November 2026 in bronze from
`P09.xls`, because the catalog's file ended with September. Those 22 rows came from EPPO's website,
whose policy forbids derived works (ADR-015), while the site's footer credits EPPO via data.go.th
under the DGA Open Government License. They also carry the wrong `diesel_premium` averages, below
the month's minimum. And they were the dashboard's latest month, so the README and the blog
draft quoted November while saying the open data runs two to three months behind.

## Decision

- **Delete the bronze rows that did not come from the catalog**: every row whose `source_file`
  does not start with `https://catalog.eppo.go.th/`. On 2026-12-18 that is the 22 rows of October
  and November 2026, `source_file = 'P09.xls'`.
- `ingestion.eppo.rows_not_from_catalog` finds them through the Iceberg table dlt writes, and
  deletes them only when asked. `python -m scripts.drop_eppo_workbook_rows` lists them;
  `--apply` deletes them. It is run once, by hand, then the `daily` run rebuilds silver and gold.
- **Quote September 2026** in the README and the blog draft: Gasohol 95 at 39.33 baht, crude oil
  61% of it.

## Consequences

- Every EPPO price on the site is under the licence its footer names.
- The dashboard's latest EPPO month goes back from November to September 2026, and moves forward
  when EPPO adds a month to the file.
- The `min <= wavg <= max` test warns on 22 rows, all EPPO's own.
- The bucket keeps no deleted objects; the rows can only come back by loading `P09.xls` again,
  and the workbook loader was removed in ADR-016.
- The screenshot in the README still shows November until it is taken again.
