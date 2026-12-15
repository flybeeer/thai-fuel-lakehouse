-- One row per transponder (MMSI) with the latest particulars the ship sent. Draught and
-- destination change every voyage, so they stay on the events.
select
    mmsi,
    arg_max(imo, received_at) as imo,
    arg_max(ship_name, received_at) as ship_name,
    arg_max(call_sign, received_at) as call_sign,
    arg_max(ship_type, received_at) as ship_type,
    arg_max(length_m, received_at) as length_m,
    arg_max(beam_m, received_at) as beam_m,
    min(received_at) as first_seen_at,
    max(received_at) as last_seen_at
from {{ ref('ais_tanker_position') }}
group by mmsi
