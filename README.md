# NOAA Global Weather Data Warehouse

Portfolio-grade data engineering project that ingests NOAA Global Hourly weather data, stores raw source files in MinIO, loads PostgreSQL, transforms the data with dbt, and orchestrates the pipeline with Apache Airflow.

The current successful run processed **203,458 raw NOAA Global Hourly records** for **15 US airport weather stations** in **2024**, producing **5,490 daily mart rows** for analytics.

## Project Overview

This project demonstrates a local end-to-end batch data platform for public weather observations:

- Ingests NOAA CSV files from public URLs
- Stores immutable raw files in a local S3-compatible MinIO bucket
- Loads raw records into PostgreSQL with idempotent station-year reloads
- Builds staging, fact, daily mart, quality, and extreme-weather models with dbt
- Runs the full workflow through an Apache Airflow DAG
- Provides validation SQL for warehouse checks and portfolio analysis

## Architecture

```text
NOAA Global Hourly public CSV
-> Python ingestion
-> MinIO bucket: raw-weather-data
-> PostgreSQL raw schema
-> dbt staging models
-> dbt marts
-> dbt tests
-> Apache Airflow orchestration
```

Raw files are stored in MinIO at:

```text
noaa_global_hourly/{year}/{station_id}.csv
```

## Tech Stack

- Python
- Apache Airflow 2.9.3
- PostgreSQL 16
- MinIO
- dbt Core
- dbt Postgres
- Docker Compose
- pandas
- psycopg2
- Pytest

## Data Source

Source: NOAA National Centers for Environmental Information, Global Hourly dataset.

URL pattern:

```text
https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{station_id}.csv
```

The backfill uses 2024 data for 15 US airport weather stations.

## Data Volume

Current successful warehouse load:

- Year: `2024`
- Stations: `15`
- Raw records: `203,458`
- Daily mart rows: `5,490`
- Raw object store: MinIO bucket `raw-weather-data`

## Warehouse Layers

- `raw.noaa_global_hourly`: raw NOAA CSV columns plus ingestion metadata
- `staging.stg_noaa_global_hourly`: parsed and typed weather observations
- `marts.fct_weather_hourly`: hourly weather fact table
- `marts.mart_station_daily_weather`: daily station-level weather metrics
- `marts.mart_station_data_quality`: completeness and quality metrics by station
- `marts.top_extreme_weather_days`: highest-impact daily weather observations

## Airflow DAG Flow

DAG name:

```text
noaa_global_weather_pipeline
```

Flow:

```text
read run config
-> download NOAA CSV to MinIO
-> load MinIO CSV to PostgreSQL raw table
-> run dbt models
-> run dbt tests
```

Manual DAG config example:

```json
{
  "year": 2024,
  "station_id": "72503014732"
}
```

## Run Docker

Create a local environment file:

```bash
cp .env.example .env
```

Build and start the local stack:

```bash
docker compose up -d --build
```

Check running services:

```bash
docker compose ps
```

Stop the stack:

```bash
docker compose down
```

## Access Airflow

Airflow UI:

```text
http://localhost:8080
```

Default credentials:

```text
username: admin
password: admin
```

## Access MinIO

MinIO Console:

```text
http://localhost:9001
```

Default credentials:

```text
username: minioadmin
password: minioadmin
```

Raw files are stored in bucket:

```text
raw-weather-data
```

## Connect with TablePlus

Use these PostgreSQL connection settings:

```text
Host: localhost
Port: 5432
Database: weather_warehouse
User: weather_user
Password: weather_password
```

Useful schemas to inspect:

```text
raw
staging
marts
```

## Backfill 2024 x 15 Stations

The backfill script loads 2024 data for 15 NOAA stations through the same working MinIO-to-PostgreSQL path used by the Airflow pipeline. It continues after station-level failures and prints a final success/failure summary.

Make the script executable:

```bash
chmod +x scripts/backfill_2024_15_stations.sh
```

Run the backfill:

```bash
./scripts/backfill_2024_15_stations.sh
```

If a NOAA station URL is unavailable, the script reports that station as failed and continues processing the remaining stations.

## Run dbt

Run dbt models:

```bash
docker compose exec airflow-webserver dbt run --project-dir dbt --profiles-dir dbt
```

Run dbt tests:

```bash
docker compose exec airflow-webserver dbt test --project-dir dbt --profiles-dir dbt
```

Run both after a backfill:

```bash
docker compose exec airflow-webserver dbt run --project-dir dbt --profiles-dir dbt
docker compose exec airflow-webserver dbt test --project-dir dbt --profiles-dir dbt
```

## Example Analytics Queries

Total raw rows:

```sql
select count(*) as total_raw_rows
from raw.noaa_global_hourly;
```

Rows by station:

```sql
select
    station_id,
    count(*) as row_count
from raw.noaa_global_hourly
group by station_id
order by row_count desc;
```

Hottest station-days:

```sql
select
    station_id,
    observation_date,
    station_name,
    max_temperature_c
from marts.mart_station_daily_weather
order by max_temperature_c desc nulls last
limit 10;
```

Windiest station-days:

```sql
select
    station_id,
    observation_date,
    station_name,
    max_wind_speed_mps
from marts.mart_station_daily_weather
order by max_wind_speed_mps desc nulls last
limit 10;
```

Data quality by station:

```sql
select
    station_id,
    total_observations,
    temperature_completeness_pct,
    missing_temperature_count,
    missing_wind_speed_count,
    missing_pressure_count
from marts.mart_station_data_quality
order by total_observations desc;
```

More validation SQL is available in:

```text
scripts/validation_queries.sql
```

## Screenshots

Recommended screenshots for a portfolio write-up:

- Airflow DAG graph showing the successful end-to-end run
- Airflow task logs for ingestion, load, dbt run, and dbt test
- MinIO bucket showing `raw-weather-data/noaa_global_hourly/2024/`
- TablePlus view of `raw.noaa_global_hourly`
- TablePlus view of `marts.mart_station_daily_weather`
- dbt test output showing successful tests

## Troubleshooting

Rebuild the custom Airflow image after dependency changes:

```bash
docker compose down
docker compose build --no-cache airflow-init airflow-webserver airflow-scheduler
docker compose up -d
```

Check Airflow container logs:

```bash
docker compose logs -f airflow-webserver
docker compose logs -f airflow-scheduler
```

Check PostgreSQL connectivity:

```bash
docker compose exec postgres psql -U weather_user -d weather_warehouse -c "select current_database(), current_user;"
```

Check raw row count:

```bash
docker compose exec postgres psql -U weather_user -d weather_warehouse -c "select count(*) from raw.noaa_global_hourly;"
```

If `dbt debug` fails because `git` is missing, rebuild the custom Airflow image. The project Dockerfile installs `git` and Python dependencies into the Airflow image.

If a backfill station fails, rerun the script or run the single station through the Airflow DAG. Loads are idempotent by `station_id` and `ingestion_year`.

## Resume Bullet

Built an end-to-end NOAA weather data warehouse using Airflow, MinIO, PostgreSQL, dbt, and Docker; ingested 203,458 raw 2024 hourly records from 15 US airport weather stations, modeled hourly facts and daily analytics marts, and implemented data quality checks and repeatable backfill automation.

## Project Screenshots

### Airflow DAG Success

![Airflow DAG Success](docs/images/airflow-dag-success.png)

### MinIO Raw Bucket

![MinIO Raw Bucket](docs/images/minio-raw-bucket.png)

### PostgreSQL Warehouse Schemas

![Warehouse Schemas](docs/images/tableplus-schemas.png)

### Row Count by Layer

![Row Count by Layer](docs/images/row-count-by-layer.png)

### Daily Weather Mart

![Daily Weather Mart](docs/images/daily-weather-mart.png)

### dbt Lineage Graph

![dbt Lineage Graph](docs/images/dbt-lineage-graph.png)