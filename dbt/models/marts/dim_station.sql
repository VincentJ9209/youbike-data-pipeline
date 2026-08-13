with ranked_snapshots as (
    select
        station_key,
        source_city,
        station_id,
        station_name,
        district,
        address,
        capacity,
        latitude,
        longitude,
        active,
        row_number() over (
            partition by source_city, station_id
            order by source_updated_at desc
        ) as latest_rank
    from {{ ref('stg_youbike_snapshots') }}
)

select
    station_key,
    source_city,
    station_id,
    station_name,
    district,
    address,
    capacity,
    latitude,
    longitude,
    active
from ranked_snapshots
where latest_rank = 1
