-- Total raw rows.
select
    count(*) as total_raw_rows
from raw.noaa_global_hourly;

-- Row count by station.
select
    station_id,
    count(*) as raw_row_count
from raw.noaa_global_hourly
group by station_id
order by raw_row_count desc, station_id;

-- Row count by layer.
select 'raw.noaa_global_hourly' as layer_name, count(*) as row_count from raw.noaa_global_hourly
union all
select 'staging.stg_noaa_global_hourly' as layer_name, count(*) as row_count from staging.stg_noaa_global_hourly
union all
select 'marts.fct_weather_hourly' as layer_name, count(*) as row_count from marts.fct_weather_hourly
union all
select 'marts.mart_station_daily_weather' as layer_name, count(*) as row_count from marts.mart_station_daily_weather
union all
select 'marts.mart_station_data_quality' as layer_name, count(*) as row_count from marts.mart_station_data_quality
union all
select 'marts.top_extreme_weather_days' as layer_name, count(*) as row_count from marts.top_extreme_weather_days
order by layer_name;

-- Top hottest stations.
select
    station_id,
    station_name,
    max(max_temperature_c) as hottest_temperature_c,
    avg(avg_temperature_c) as avg_daily_temperature_c
from marts.mart_station_daily_weather
group by station_id, station_name
order by hottest_temperature_c desc nulls last
limit 15;

-- Windiest stations.
select
    station_id,
    station_name,
    max(max_wind_speed_mps) as max_wind_speed_mps,
    avg(avg_wind_speed_mps) as avg_daily_wind_speed_mps
from marts.mart_station_daily_weather
group by station_id, station_name
order by max_wind_speed_mps desc nulls last
limit 15;

-- Data quality by station.
select
    station_id,
    first_observation_date,
    last_observation_date,
    total_observations,
    missing_temperature_count,
    missing_dew_point_count,
    missing_wind_speed_count,
    missing_visibility_count,
    missing_pressure_count,
    temperature_completeness_pct
from marts.mart_station_data_quality
order by total_observations desc, station_id;
