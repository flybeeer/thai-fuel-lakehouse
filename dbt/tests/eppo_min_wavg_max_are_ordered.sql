-- The weighted average should lie between the month's minimum and maximum; a small tolerance
-- absorbs rounding. It warns instead of failing because EPPO's own workbook breaks this in a
-- few months (33 of 3,500 rows on 2026-12-13, e.g. diesel_premium all of 2026), and silver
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
