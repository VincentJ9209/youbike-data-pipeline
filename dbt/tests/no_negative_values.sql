select *
from {{ ref('fct_station_availability') }}
where capacity < 0
   or available_bikes < 0
   or available_docks < 0
