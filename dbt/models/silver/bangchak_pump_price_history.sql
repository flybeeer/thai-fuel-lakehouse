-- Type 2 history of Bangchak pump prices, derived from the daily snapshots in bronze rather
-- than kept by a dbt snapshot, so it can be rebuilt from bronze at any time (ADR-006).
--
-- valid_from is the first fetch day that showed the price, so it is only as precise as the
-- fetch schedule. last_seen_on is the last fetch day that still showed it: after that day the
-- price is only assumed. Days before 2026-12-13 come from Bangchak's price history page
-- (ADR-019), one row per day like a fetch, so they need no separate handling.
-- PriceYesterday/PriceTomorrow are not used: "yesterday" is the price before the last
-- announcement, not the price on the previous calendar day.
with observed as (
    select
        product_name,
        snapshot_date,
        price_today_thb as price_thb_per_litre,
        oil_price_id
    from {{ source('bronze', 'bangchak_price_snapshot') }}
    where price_today_thb is not null
),

flagged as (
    select
        *,
        coalesce(
            price_thb_per_litre
            <> lag(price_thb_per_litre) over (
                partition by product_name order by snapshot_date
            ),
            true
        ) as is_change
    from observed
),

islands as (
    select
        *,
        sum(case when is_change then 1 else 0 end) over (
            partition by product_name order by snapshot_date
        ) as island
    from flagged
),

intervals as (
    select
        product_name,
        island,
        any_value(price_thb_per_litre) as price_thb_per_litre,
        min(snapshot_date) as valid_from,
        max(snapshot_date) as last_seen_on,
        arg_min(oil_price_id, snapshot_date) as first_seen_oil_price_id
    from islands
    group by product_name, island
)

select
    product_name,
    price_thb_per_litre,
    valid_from,
    last_seen_on,
    first_seen_oil_price_id,
    lead(valid_from) over (partition by product_name order by valid_from) as valid_to,
    lead(valid_from) over (partition by product_name order by valid_from) is null as is_latest
from intervals
