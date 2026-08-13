select
    source_city,
    station_id,
    source_city || ':' || station_id as station_key,
    station_name,
    district,
    address,
    capacity,
    available_bikes,
    available_docks,
    latitude,
    longitude,
    active,
    source_updated_at,
    captured_at
from {{ source('raw', 'raw_youbike_snapshot') }}
