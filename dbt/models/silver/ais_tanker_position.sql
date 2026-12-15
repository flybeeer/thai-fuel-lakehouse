-- Tanker positions near Norwegian terminals, one per ship and ten-minute slot.
select
    event_id,
    cast(mmsi as bigint) as mmsi,
    received_at,
    latitude,
    longitude,
    speed_knots,
    course_degrees,
    cast(nav_status as bigint) as nav_status,
    cast(imo as bigint) as imo,
    ship_name,
    call_sign,
    cast(ship_type as bigint) as ship_type,
    cast(length_m as bigint) as length_m,
    cast(beam_m as bigint) as beam_m,
    draught_m,
    destination
from {{ source('bronze', 'ais_tanker_position') }}
