select
    station_id,
    min(observation_date) as first_observation_date,
    max(observation_date) as last_observation_date,
    count(*) as total_observations,
    count(*) filter (where temperature_c is null) as missing_temperature_count,
    count(*) filter (where dew_point_c is null) as missing_dew_point_count,
    count(*) filter (where wind_speed_mps is null) as missing_wind_speed_count,
    count(*) filter (where visibility_m is null) as missing_visibility_count,
    count(*) filter (where sea_level_pressure_hpa is null) as missing_pressure_count,
    round(100.0 * count(*) filter (where temperature_c is not null) / nullif(count(*), 0), 2) as temperature_completeness_pct
from {{ ref('fct_weather_hourly') }}
group by 1
