select
    station_key,
    source_updated_at
from {{ ref('fct_station_availability') }}
group by 1, 2
having count(*) > 1
