-- A tanker entering or leaving a terminal's zone, found where consecutive positions of a ship
-- fall on different sides of the zone's edge.
--
-- Positions come at most every ten minutes and the bridge can be down, so event_at is when the
-- change was first seen. minutes_since_previous_position says how late that can be; it is null
-- when the ship was already inside the first time it was seen.
with distances as (
    select
        positions.mmsi,
        positions.received_at,
        positions.draught_m,
        positions.destination,
        terminals.terminal_code,
        terminals.zone_radius_km,
        {{ distance_km(
            'positions.latitude', 'positions.longitude',
            'terminals.latitude', 'terminals.longitude'
        ) }} as distance_km
    from {{ ref('ais_tanker_position') }} as positions
    cross join {{ ref('oil_terminals') }} as terminals
),

compared as (
    select
        *,
        distance_km <= zone_radius_km as is_inside,
        lag(distance_km <= zone_radius_km) over ship_at_terminal as was_inside,
        lag(received_at) over ship_at_terminal as previous_received_at
    from distances
    window ship_at_terminal as (partition by mmsi, terminal_code order by received_at)
)

select
    mmsi,
    terminal_code,
    received_at as event_at,
    distance_km,
    draught_m,
    destination,
    case when is_inside then 'enter' else 'exit' end as event_type,
    date_diff('second', previous_received_at, received_at) / 60.0
        as minutes_since_previous_position
from compared
where is_inside <> coalesce(was_inside, false)
