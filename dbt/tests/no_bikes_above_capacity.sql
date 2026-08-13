select *
from {{ ref('fct_station_availability') }}
where available_bikes > capacity
