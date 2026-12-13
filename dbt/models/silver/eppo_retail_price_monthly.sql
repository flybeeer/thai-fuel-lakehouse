-- product_code is the stable key; product_header keeps the workbook's own label for lineage.
-- Units differ by product (LPG for homes and industry is per kg), so they come from the seed;
-- a left join plus not_null tests makes a product missing from the seed fail the build.
select
    prices.price_month,
    prices.product_code,
    products.fuel_group,
    prices.product_header,
    products.unit,
    prices.min_thb,
    prices.wavg_thb,
    prices.max_thb,
    prices.source_file,
    prices.fetched_at_utc
from {{ source('bronze', 'eppo_retail_price_monthly') }} as prices
left join {{ ref('eppo_products') }} as products
    on prices.product_code = products.product_code
where coalesce(prices.min_thb, prices.wavg_thb, prices.max_thb) is not null
