# Architecture

```text
NOAA Public URL
  -> Apache Airflow DAG
  -> Python ingestion
  -> MinIO raw data lake
  -> Python PostgreSQL loader
  -> raw.noaa_global_hourly
  -> dbt staging models
  -> dbt fact and mart models
  -> analytics queries
```

MinIO is used as local S3-compatible object storage for raw NOAA CSV files. The pipeline stores each station/year file in bucket `raw-weather-data`.

Object path format:

```text
noaa_global_hourly/{year}/{station_id}.csv
```

The MVP ingests one station and one year per run. Re-running the same station and year is idempotent because the loader deletes existing raw rows for that station/year before inserting the current CSV contents from MinIO.

NOAA source URL pattern:

```text
https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{station_id}.csv
```
