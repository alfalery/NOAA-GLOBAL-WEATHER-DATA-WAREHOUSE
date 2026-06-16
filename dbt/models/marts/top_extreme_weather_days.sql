select
    station_id,
    observation_date,
    station_name,
    observation_count,
    max_temperature_c,
    min_temperature_c,
    max_wind_speed_mps,
    avg_visibility_m,
    avg_sea_level_pressure_hpa
from {{ ref('mart_station_daily_weather') }}
where max_temperature_c is not null
   or min_temperature_c is not null
   or max_wind_speed_mps is not null
order by max_temperature_c desc nulls last, max_wind_speed_mps desc nulls last
limit 100
