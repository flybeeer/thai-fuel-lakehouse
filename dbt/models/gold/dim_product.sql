-- One row per product_code, whichever source sells or reports it.
select
    product_code,
    fuel_group,
    unit,
    in_eppo,
    product_code in (
        select bangchak_products.product_code
        from {{ ref('bangchak_products') }} as bangchak_products
    ) as in_bangchak
from {{ ref('products') }}
