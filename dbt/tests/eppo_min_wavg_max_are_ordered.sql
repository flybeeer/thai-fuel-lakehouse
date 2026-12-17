-- The weighted average should lie between the month's minimum and maximum; a small tolerance
-- absorbs rounding. It warns instead of failing because EPPO's own workbook breaks this in a
-- few months (22 rows in its open data file on 2026-12-17; 34 in the old P09.xls, whose
-- diesel_premium averages for 2026 were wrong, ADR-016), and silver
-- keeps the source's numbers rather than guessing which one is wrong.
{{ config(severity='warn') }}

select
    price_month,
    product_code,
    min_thb,
    wavg_thb,
    max_thb
from {{ ref('eppo_retail_price_monthly') }}
where
    min_thb > wavg_thb + 0.01
    or wavg_thb > max_thb + 0.01
