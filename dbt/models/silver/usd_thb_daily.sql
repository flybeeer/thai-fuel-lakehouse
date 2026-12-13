-- BOT publishes a rate for Thai business days only; gaps are filled in gold, not here.
select
    rate_date,
    thb_per_usd,
    source_last_updated,
    fetched_at_utc
from {{ source('bronze', 'bot_fx_daily') }}
