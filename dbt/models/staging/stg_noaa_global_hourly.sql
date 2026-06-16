with source as (
    select * from {{ source('raw', 'noaa_global_hourly') }}
),

parsed as (
    select
        station as station_id_source,
        station_id,
        date::timestamp as observation_timestamp,
        date::date as observation_date,
        nullif(source, '') as source_code,
        nullif(latitude, '')::numeric as latitude,
        nullif(longitude, '')::numeric as longitude,
        nullif(elevation, '')::numeric as elevation_m,
        nullif(name, '') as station_name,
        nullif(report_type, '') as report_type,
        nullif(call_sign, '') as call_sign,
        nullif(quality_control, '') as quality_control,

        case when split_part(tmp, ',', 1) in ('', '+9999', '-9999', '9999') then null else split_part(tmp, ',', 1)::numeric / 10 end as temperature_c,
        nullif(split_part(tmp, ',', 2), '') as temperature_quality_flag,

        case when split_part(dew, ',', 1) in ('', '+9999', '-9999', '9999') then null else split_part(dew, ',', 1)::numeric / 10 end as dew_point_c,
        nullif(split_part(dew, ',', 2), '') as dew_point_quality_flag,

        case when split_part(wnd, ',', 1) in ('', '999') then null else split_part(wnd, ',', 1)::int end as wind_direction_degree,
        nullif(split_part(wnd, ',', 2), '') as wind_direction_quality_flag,
        nullif(split_part(wnd, ',', 3), '') as wind_type_code,
        case when split_part(wnd, ',', 4) in ('', '9999') then null else split_part(wnd, ',', 4)::numeric / 10 end as wind_speed_mps,
        nullif(split_part(wnd, ',', 5), '') as wind_speed_quality_flag,

        case when split_part(vis, ',', 1) in ('', '999999') then null else split_part(vis, ',', 1)::int end as visibility_m,
        nullif(split_part(vis, ',', 2), '') as visibility_quality_flag,

        case when split_part(slp, ',', 1) in ('', '99999') then null else split_part(slp, ',', 1)::numeric / 10 end as sea_level_pressure_hpa,
        nullif(split_part(slp, ',', 2), '') as sea_level_pressure_quality_flag,

        ingestion_year::int as ingestion_year,
        source_url,
        object_path,
        ingested_at
    from source
)

select * from parsed
