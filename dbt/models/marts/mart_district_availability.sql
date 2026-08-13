select
    source_city,
    district,
    date_trunc('hour', source_updated_at) as snapshot_hour,
    count(*) as station_count,
    avg(available_bikes) as avg_available_bikes,
    avg(availability_ratio) as avg_availability_ratio,
    count(*) filter (where available_bikes = 0) as empty_station_count,
    count(*) filter (where available_docks = 0) as full_station_count
from {{ ref('fct_station_availability') }}
group by 1, 2, 3
