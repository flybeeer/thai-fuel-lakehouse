# ADR-020: Oil fund rates and taxes per fuel from OFFO's open price structure files

Status: Accepted. Adds a source; the front page of ADR-018 splits its bars further.

## Context

The front page split each Bangchak price into crude and "everything else": taxes, the oil fund,
refining and marketing margins together. The owner asked for the oil fund per fuel.

The Office of the Oil Fuel Fund (OFFO, สกนช.) publishes "โครงสร้างราคาน้ำมัน" on the Government
Data Catalog (`gdpublish-oil-fund-rate`) under the Open Data Common licence, the licence label of
EPPO's file in ADR-016. Each time the oil fund committee changes its rates, OFFO adds an XLSX file
with the Bangkok price structure in baht per litre for seven fuels: refinery price, excise and
municipal tax, oil fund, conservation fund, wholesale price, VAT, marketing margin and retail
price. On 2026-12-20 the catalog held 144 files, announced from 2026-04-08 to 2026-11-27. The
catalog's API and the files on offo.or.th answer scripts.

The catalog copies OFFO's files late and unevenly: the 2026-05-14 file was added on 2026-06-02,
the 2026-06-15 file on 2026-07-01, the 2026-11-27 file the same day. None arrived after
2026-11-27 although OFFO's own page (`/th/oil-price-structure-adjusted`) listed files up to one in
force from 2026-12-20. That page is not an option: OFFO's website policy (`/th/site-policy`)
forbids automated access other than through the channels OFFO provides, copying, and derived
works without express permission. The catalog is such a channel, and its licence allows reuse.

OFFO gives rates per litre, not money collected: a total per fuel would need sales volumes, for
which no open source was found. The owner chose the rate.

What the files hold, checked on all 144:

- The columns move: a DISCOUNT column (−1.40 to −5 baht) comes and goes, and the refinery
  column was once headed "djvo". Every row's parts add up to its wholesale price within 0.02.
- Every file repeats a "H-DIESEL B 20" row with the March 2025 structure (oil fund 0.87) next to
  the current "H-DIESEL B20" row.
- On 2026-05-14, GASOHOL91's oil fund reads "2.39*", but its parts add up to the wholesale price
  only with no oil fund.
- The file name carries the announcement day. The sheet name, "อัตราเงินกองทุนฯ ณ 16 มิ.ย.69"
  (rates as of), is the same day in 62 files, one day later in 60, two days later in 11, a day
  earlier in 4 and four days later in 1. Six sheets have no year; six early ones carry no
  "rates as of" date at all ("หลังปรับ", "ประชุม กบน. 10 เม.ย.69").
- Six effective dates have two files; the later one is a correction.

## Decision

- **Load OFFO's files into `bronze/offo_price_structure`**, one row per effective date and fuel,
  upserted. `ingestion/offo.py` finds the columns by their labels, fails on an unknown fuel, a
  missing column or a row that does not add up, and skips a row carrying a footnote mark rather
  than guess its value. The effective date is the sheet's "rates as of" date when it has one,
  else the announcement day; a later file wins a shared date.
- **The `daily` job downloads the files added to the catalog after the newest one in bronze**
  (`file_added_at`), so a batch of late files arriving at once is read whole. Not by address:
  bronze keeps only the later of two files that share a date, and the first version compared
  addresses, so the next run reloaded the six earlier files over their corrections (on 2026-12-20 the
  site showed 3.86 instead of 3.43 for Gasohol 95 on 2026-11-26; `--all` repairs it); `python -m ingestion.offo --all` reads every file again.
  When the catalog or offo.or.th is down, the load is skipped with a warning, as for EPPO.
  Freshness on the load time warns after 14 days without a new file and never errors, because
  the gap is the catalog's, not the pipeline's.
- **Silver `oil_fund_rate`** turns the structures into intervals per product through the seed
  `offo_fuels`; "H-DIESEL B 20" maps to nothing. Gold `fct_pump_price_daily` takes, per day and
  product, the structure in force (ASOF join): oil fund, excise plus municipal tax, and the 7% VAT
  included in the pump price.
- **Mapping**: Bangchak's products map to OFFO's fuels through their existing `product_code`
  (Gasohol 95 S EVO to GASOHOL95 E10, Hi Diesel S to H-DIESEL B7, and so on). OFFO lists no
  premium 98 or premium diesel, so those get no oil fund or excise.
- **Front page**: bars split into crude, taxes (excise, municipal tax, VAT), oil fund and
  everything else; a subsidy (negative oil fund) is drawn as a dashed end past the price, the
  part the fund pays. A chart shows the chosen product's oil fund rate over time. Colours are
  palette slots 7 (taxes) and 4 (fund), checked for colour vision in both modes. The day the
  rate took effect (`oil_fund_effective_date`) is shown under the bars, in the fund chart's
  caption and tooltip, and as a table column, so a reader sees when the catalog is behind.
- **Credit**: the footer names the Office of the Oil Fuel Fund, the Government Data Catalog and
  Open Data Common. Three recorded files are test fixtures.

## Consequences

- The split is an estimate for Bangchak: OFFO's structure is a Bangkok reference, and on
  2026-12-13 Bangchak's prices differed from OFFO's reference retail prices by up to 0.75 baht. VAT is exact for
  the pump price; excise and the fund are per litre whoever sells.
- The DISCOUNT column is not counted as tax; it stays in "everything else", because the files do
  not say what it is.
- No oil fund before 2026-04-08. Days after the catalog's latest file carry its rate, which can
  be weeks old (26 November on 2026-12-20); the page names that date. When late files arrive,
  the next build corrects those days, since gold is rebuilt from bronze. A rate change missing
  from the catalog stays hidden behind the one before it.
- One more site in the `daily` job, slow at times (some downloads took tens of seconds).
