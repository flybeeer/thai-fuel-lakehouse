-- One row per trading day. Bars without a close are dropped: Yahoo sometimes returns an
-- empty bar for the current session before it settles.
select
    trade_date,
    symbol,
    open_usd as open_usd_per_bbl,
    high_usd as high_usd_per_bbl,
    low_usd as low_usd_per_bbl,
    close_usd as close_usd_per_bbl,
    volume as contracts_traded,
    fetched_at_utc
from {{ source('bronze', 'brent_daily') }}
where close_usd is not null
