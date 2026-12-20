-- OFFO's price structure per fuel as intervals: each row holds from its effective date until the
-- next change of that fuel's structure (ADR-020). Fuels map to product_code through the seed;
-- "H-DIESEL B 20", an old row every file still carries, maps to nothing and drops out here.
with structure as (
    select
        fuels.product_code,
        bronze.effective_date,
        bronze.oil_fund_thb,
        bronze.conservation_fund_thb,
        bronze.excise_tax_thb,
        bronze.municipal_tax_thb,
        bronze.discount_thb,
        bronze.ex_refinery_thb,
        bronze.wholesale_thb,
        bronze.retail_thb,
        bronze.source_file
    from {{ source('bronze', 'offo_price_structure') }} as bronze
    inner join {{ ref('offo_fuels') }} as fuels
        on bronze.fuel = fuels.offo_fuel
)

select
    product_code,
    effective_date as valid_from,
    lead(effective_date) over (
        partition by product_code order by effective_date
    ) as valid_to,
    oil_fund_thb as oil_fund_thb_per_litre,
    conservation_fund_thb as conservation_fund_thb_per_litre,
    excise_tax_thb + municipal_tax_thb as excise_tax_thb_per_litre,
    discount_thb as discount_thb_per_litre,
    ex_refinery_thb as ex_refinery_thb_per_litre,
    wholesale_thb as wholesale_thb_per_litre,
    retail_thb as reference_retail_thb_per_litre,
    source_file
from structure
