-- One row per month and EPPO product, from 2003: Bangkok retail prices next to the month's
-- average USD/THB rate and Brent price. Brent in baht converts each trading day at that day's
-- rate before averaging. The gap to Brent is only given for products sold by the litre.
with fx_monthly as (
    select
        cast(date_trunc('month', rate_date) as date) as price_month,
        avg(thb_per_usd) as thb_per_usd_avg,
        count(*) as fx_days
    from {{ ref('usd_thb_daily') }}
    group by 1
),

brent_in_baht as (
    select
        brent.trade_date,
        brent.close_usd_per_bbl,
        brent.close_usd_per_bbl * fx.thb_per_usd / {{ var('litres_per_barrel') }}
            as close_thb_per_litre
    from {{ ref('brent_daily') }} as brent
    asof left join {{ ref('usd_thb_daily') }} as fx
        on brent.trade_date >= fx.rate_date
),

brent_monthly as (
    select
        cast(date_trunc('month', trade_date) as date) as price_month,
        avg(close_usd_per_bbl) as brent_usd_per_bbl_avg,
        avg(close_thb_per_litre) as brent_thb_per_litre_avg,
        count(*) as brent_days
    from brent_in_baht
    group by 1
)

select
    retail.price_month,
    retail.product_code,
    retail.fuel_group,
    retail.unit,
    retail.min_thb as retail_min_thb,
    retail.wavg_thb as retail_wavg_thb,
    retail.max_thb as retail_max_thb,
    fx_monthly.thb_per_usd_avg,
    fx_monthly.fx_days,
    brent_monthly.brent_usd_per_bbl_avg,
    brent_monthly.brent_thb_per_litre_avg,
    brent_monthly.brent_days,
    case
        when retail.unit = 'THB/litre'
            then retail.wavg_thb - brent_monthly.brent_thb_per_litre_avg
    end as retail_minus_brent_thb_per_litre
from {{ ref('eppo_retail_price_monthly') }} as retail
left join fx_monthly
    on retail.price_month = fx_monthly.price_month
left join brent_monthly
    on retail.price_month = brent_monthly.price_month
