-- One row per day and Bangchak product: the pump price that day next to the USD/THB rate and
-- the Brent spot price, both as of the latest value published on or before that day, and the
-- oil fund rate and excise tax of OFFO's latest price structure on or before that day (ADR-020).
-- VAT is the 7% included in the pump price. Products OFFO does not list (premium 98 and premium
-- diesel) and days before its first structure have no oil fund or excise figures.
--
-- Days come from the SCD2 intervals. A closed interval runs to the day before the next price;
-- the latest one stops at last_seen_on, so the table never claims a price nobody has seen.
with history as (
    select
        history.product_name as bangchak_product_name,
        products.product_code,
        history.price_thb_per_litre,
        history.valid_from,
        coalesce(history.valid_to - 1, history.last_seen_on) as valid_through
    from {{ ref('bangchak_pump_price_history') }} as history
    left join {{ ref('bangchak_products') }} as products
        on history.product_name = products.bangchak_product_name
),

days as (
    select
        bangchak_product_name,
        product_code,
        price_thb_per_litre,
        cast(
            unnest(generate_series(valid_from, valid_through, interval 1 day)) as date
        ) as price_date
    from history
)

select
    days.price_date,
    days.product_code,
    days.bangchak_product_name,
    days.price_thb_per_litre as pump_price_thb_per_litre,
    fx.rate_date as fx_rate_date,
    fx.thb_per_usd,
    brent.trade_date as brent_trade_date,
    brent.spot_usd_per_bbl as brent_usd_per_bbl,
    brent.spot_usd_per_bbl * fx.thb_per_usd / {{ var('litres_per_barrel') }}
        as brent_thb_per_litre,
    days.price_thb_per_litre
    - brent.spot_usd_per_bbl * fx.thb_per_usd / {{ var('litres_per_barrel') }}
        as pump_minus_brent_thb_per_litre,
    fund.valid_from as oil_fund_effective_date,
    fund.oil_fund_thb_per_litre,
    fund.excise_tax_thb_per_litre,
    days.price_thb_per_litre * {{ var('vat_rate') }} / (1 + {{ var('vat_rate') }})
        as vat_thb_per_litre
from days
asof left join {{ ref('usd_thb_daily') }} as fx
    on days.price_date >= fx.rate_date
asof left join {{ ref('brent_daily') }} as brent
    on days.price_date >= brent.trade_date
asof left join {{ ref('oil_fund_rate') }} as fund
    on
        days.product_code = fund.product_code
        and days.price_date >= fund.valid_from
