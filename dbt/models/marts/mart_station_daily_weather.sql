select
    station_id,
    observation_date,
    min(station_name) as station_name,
    count(*) as observation_count,
    avg(temperature_c) as avg_temperature_c,
    min(temperature_c) as min_temperature_c,
    max(temperature_c) as max_temperature_c,
    avg(dew_point_c) as avg_dew_point_c,
    avg(wind_speed_mps) as avg_wind_speed_mps,
    max(wind_speed_mps) as max_wind_speed_mps,
    avg(visibility_m) as avg_visibility_m,
    avg(sea_level_pressure_hpa) as avg_sea_level_pressure_hpa
from {{ ref('fct_weather_hourly') }}
group by 1, 2
