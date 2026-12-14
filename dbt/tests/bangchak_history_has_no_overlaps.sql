-- Each product must have exactly one price on any day: intervals are ordered, non-empty and
-- each one ends where the next begins.
with ordered as (
    select
        product_name,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by product_name order by valid_from) as next_valid_from
    from {{ ref('bangchak_pump_price_history') }}
)

select *
from ordered
where
    valid_to <= valid_from
    or valid_to is distinct from next_valid_from
