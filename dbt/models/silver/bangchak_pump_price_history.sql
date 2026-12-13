-- Type 2 history of Bangchak pump prices, derived from the daily snapshots in bronze rather
-- than kept by a dbt snapshot, so it can be rebuilt from bronze at any time (ADR-006).
--
-- valid_from is the first fetch day that showed the price, so it is only as precise as the
-- fetch schedule. PriceYesterday/PriceTomorrow are not used: "yesterday" is the price before
-- the last announcement, not the price on the previous calendar day.
with observed as (
    select
        product_name,
        snapshot_date,
        price_today_thb as price_thb_per_litre,
        oil_price_id
    from {{ source('bronze', 'bangchak_price_snapshot') }}
    where price_today_thb is not null
),

compared as (
    select
        *,
        lag(price_thb_per_litre) over (
            partition by product_name order by snapshot_date
        ) as previous_price_thb_per_litre
    from observed
),

changes as (
    select
        product_name,
        snapshot_date as valid_from,
        price_thb_per_litre,
        oil_price_id
    from compared
    where
        previous_price_thb_per_litre is null
        or previous_price_thb_per_litre <> price_thb_per_litre
),

ranged as (
    select
        *,
        lead(valid_from) over (partition by product_name order by valid_from) as valid_to
    from changes
)

select
    product_name,
    price_thb_per_litre,
    valid_from,
    valid_to,
    oil_price_id as first_seen_oil_price_id,
    valid_to is null as is_latest
from ranged
