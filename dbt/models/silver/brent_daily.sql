-- One row per trading day with a published Europe Brent spot price.
select
    price_date as trade_date,
    series,
    price_usd as spot_usd_per_bbl,
    released_on,
    fetched_at_utc
from {{ source('bronze', 'brent_spot_daily') }}
