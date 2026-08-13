select
    station_key,
    source_city,
    district,
    source_updated_at,
    captured_at,
    capacity,
    available_bikes,
    available_docks,
    available_bikes::numeric / nullif(capacity, 0) as availability_ratio
from {{ ref('stg_youbike_snapshots') }}
