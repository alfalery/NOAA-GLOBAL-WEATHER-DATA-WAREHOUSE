# PRD: NOAA Global Weather Data Warehouse

## 1. Project Overview

NOAA Global Weather Data Warehouse is an end-to-end data engineering project that collects, stores, transforms, validates, and analyzes global weather data from NOAA Global Hourly.

The project uses a URL-based ingestion pipeline. Weather data is downloaded directly from NOAA public URLs, stored in MinIO as a local S3-compatible raw data lake, loaded into PostgreSQL, transformed with dbt, and orchestrated with Apache Airflow.

This project is designed as a data engineering portfolio project. It demonstrates practical skills in data ingestion, orchestration, data warehousing, transformation, data quality, and analytics modeling.

## 2. Problem Statement

NOAA provides a large amount of global hourly weather data. The data is available by year and station ID, but it is not directly ready for analytics.

The raw files need to be downloaded, validated, loaded into a warehouse, cleaned, parsed, transformed, and modeled into analytics-ready tables.

This project solves that problem by building an automated pipeline that ingests NOAA weather data from public URLs and produces daily station-level weather analytics.

## 3. Goals

The main goals of this project are:

* Build a URL-based ingestion pipeline from NOAA Global Hourly.
* Store raw source files in MinIO object storage.
* Load raw CSV data into PostgreSQL.
* Build raw, staging, fact, and mart layers.
* Transform data using dbt.
* Orchestrate the pipeline using Apache Airflow.
* Add data quality checks using dbt tests.
* Create analytics-ready weather marts.
* Provide SQL queries for analysis.
* Prepare clear documentation for portfolio review.

## 4. Non-Goals

The following items are outside the MVP scope:

* Building a machine learning model.
* Using a cloud data warehouse.
* Ingesting the entire NOAA global dataset at once.
* Building a real-time streaming pipeline.
* Building an AI agent.
* Replacing official weather forecasting systems.

## 5. Target Users

The target users are:

* Junior data engineers.
* Data analysts.
* Technical recruiters.
* Hiring managers.
* Users who want to explore weather data using analytics tables.

## 6. Data Source

### 6.1 Primary Source

The primary data source is NOAA Global Hourly.

The data is accessed using the following public URL pattern:

```text
https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{station_id}.csv
```

Example:

```text
https://www.ncei.noaa.gov/data/global-hourly/access/2024/72503014732.csv
```

### 6.2 Data Format

The source data format is:

```text
CSV
```

Each file represents hourly weather observations for one station in one year.

### 6.3 Main Source Fields

The main fields used in this project are:

```text
STATION
DATE
SOURCE
LATITUDE
LONGITUDE
ELEVATION
NAME
REPORT_TYPE
CALL_SIGN
QUALITY_CONTROL
WND
CIG
VIS
TMP
DEW
SLP
```

Some NOAA fields use encoded values and need additional parsing.

Example:

```text
TMP = +0230,1
```

This means:

```text
temperature = 23.0°C
quality_flag = 1
```

## 7. Business Questions

The data warehouse should answer the following questions:

1. What is the daily temperature trend for each weather station?
2. Which day had the highest maximum temperature?
3. Which station had the highest average temperature?
4. What is the daily wind speed trend?
5. Are there missing weather observations for a station?
6. How many observations are available per day?
7. What is the data quality status for each station?
8. Which days had extreme weather conditions?
9. How does temperature compare across stations?
10. What are the trends for visibility, dew point, and sea level pressure?

## 8. Tech Stack

### 8.1 Orchestration

Tool:

```text
Apache Airflow
```

Purpose:

* Schedule the pipeline.
* Manage task dependencies.
* Run ingestion, loading, dbt run, and dbt test tasks.
* Monitor DAG execution.
* Retry failed tasks automatically.

### 8.2 Data Transformation

Tool:

```text
dbt
```

Purpose:

* Build staging models.
* Build fact tables.
* Build analytics marts.
* Run data quality tests.
* Generate model documentation and lineage.

### 8.3 Data Warehouse

Tool:

```text
PostgreSQL
```

Purpose:

* Store raw data.
* Store staging models.
* Store analytics marts.
* Act as a local warehouse for portfolio demonstration.

### 8.3.1 Raw Data Lake

Tool:

```text
MinIO
```

Purpose:

* Store raw NOAA CSV files in local S3-compatible object storage.
* Preserve source files before warehouse loading.
* Provide a realistic object-storage layer for the portfolio architecture.

### 8.4 Data Ingestion

Tool:

```text
Python
```

Main libraries:

```text
requests
pandas
sqlalchemy
psycopg2
pyyaml
```

Purpose:

* Download CSV files from NOAA URLs.
* Save raw files to MinIO.
* Validate downloaded files.
* Load CSV data from MinIO into PostgreSQL.

### 8.5 Environment

Tool:

```text
Docker Compose
```

Purpose:

* Run PostgreSQL.
* Run MinIO.
* Run Airflow webserver.
* Run Airflow scheduler.
* Run supporting services in a reproducible environment.

### 8.6 Data Quality

Tool:

```text
dbt tests
```

Purpose:

* Validate required fields.
* Validate unique records.
* Validate accepted values.
* Validate numeric ranges.
* Validate minimum row counts.

## 9. System Architecture

The system flow is:

```text
NOAA Public URL
        ↓
Apache Airflow DAG
        ↓
Python Ingestion Task
        ↓
Raw Landing Zone
        ↓
PostgreSQL Raw Table
        ↓
dbt Staging Models
        ↓
dbt Fact and Mart Models
        ↓
Analytics Queries or Dashboard
```

## 10. Data Layers

### 10.1 Raw Landing Zone

Path:

```text
noaa_global_hourly/{year}/{station_id}.csv
```

Purpose:

* Store original files from NOAA.
* Keep source data reproducible.
* Help debugging when loading fails.

### 10.2 Raw Database Layer

Schema:

```text
raw
```

Table:

```text
raw.noaa_global_hourly
```

Purpose:

* Store NOAA data in its original structure.
* Keep encoded NOAA fields before parsing.
* Add ingestion metadata.

Metadata fields:

```text
ingestion_year
station_id
source_url
ingested_at
object_path
```

### 10.3 Staging Layer

Schema:

```text
staging
```

Model:

```text
staging.stg_noaa_global_hourly
```

Purpose:

* Rename columns into consistent naming.
* Parse encoded fields such as TMP, DEW, WND, VIS, and SLP.
* Convert data types.
* Remove invalid records.
* Standardize timestamps.

### 10.4 Mart Layer

Schema:

```text
analytics
```

Models:

```text
analytics.fct_weather_hourly
analytics.mart_station_daily_weather
analytics.mart_station_data_quality
analytics.top_extreme_weather_days
```

Purpose:

* Provide analytics-ready tables.
* Create daily station-level weather summaries.
* Create data quality summaries.
* Identify extreme weather days.

## 11. Airflow DAG Design

DAG name:

```text
noaa_global_weather_pipeline
```

Schedule:

```text
@daily
```

Main parameters:

```text
year
station_id
```

Main task flow:

```text
start
↓
validate_source_url
↓
download_noaa_to_minio
↓
validate_minio_object
↓
load_minio_to_postgres
↓
run_dbt_models
↓
run_dbt_tests
↓
generate_pipeline_summary
↓
end
```

### 11.1 Task: validate_source_url

Purpose:

* Check whether the NOAA source URL exists.
* Prevent downloading empty files or invalid URLs.

Output:

```text
source_url
status_code
is_available
```

### 11.2 Task: download_noaa_to_minio

Purpose:

* Download CSV data from NOAA.
* Save the file into MinIO.
* Skip download if the file already exists and is valid.

Output:

```text
object_path
file_size_bytes
downloaded_at
```

### 11.3 Task: validate_minio_object

Purpose:

* Check file size.
* Check CSV header.
* Check required columns.
* Check minimum row count.

Required columns:

```text
STATION
DATE
LATITUDE
LONGITUDE
NAME
TMP
WND
```

### 11.4 Task: load_minio_to_postgres

Purpose:

* Load CSV data into the raw table.
* Add ingestion metadata.
* Support idempotent loading.

Idempotency rule:

```text
If data for the same station_id and year already exists, delete the old batch and reload it.
```

### 11.5 Task: run_dbt_models

Purpose:

* Run dbt models.
* Build staging, fact, and mart tables.

Command:

```bash
dbt run
```

### 11.6 Task: run_dbt_tests

Purpose:

* Run dbt tests.
* Stop the pipeline if critical tests fail.

Command:

```bash
dbt test
```

### 11.7 Task: generate_pipeline_summary

Purpose:

* Generate a pipeline summary after successful execution.
* Show raw row count.
* Show mart row count.
* Show dbt test status.
* Show pipeline duration.

## 12. dbt Model Design

### 12.1 Source

Source table:

```text
raw.noaa_global_hourly
```

### 12.2 Staging Model

Model:

```text
stg_noaa_global_hourly
```

Main columns:

```text
station_id
station_name
observation_timestamp
observation_date
latitude
longitude
elevation
temperature_c
dew_point_c
wind_direction_degree
wind_speed_mps
visibility_m
sea_level_pressure_hpa
report_type
quality_control
source_url
ingested_at
```

### 12.3 Fact Model

Model:

```text
fct_weather_hourly
```

Granularity:

```text
1 row = 1 station + 1 observation timestamp
```

### 12.4 Daily Weather Mart

Model:

```text
mart_station_daily_weather
```

Granularity:

```text
1 row = 1 station + 1 date
```

Metrics:

```text
observation_count
avg_temperature_c
min_temperature_c
max_temperature_c
avg_dew_point_c
avg_wind_speed_mps
max_wind_speed_mps
avg_visibility_m
avg_sea_level_pressure_hpa
```

### 12.5 Data Quality Mart

Model:

```text
mart_station_data_quality
```

Metrics:

```text
total_rows
missing_temperature_count
missing_wind_count
missing_visibility_count
missing_pressure_count
first_observation_timestamp
last_observation_timestamp
```

### 12.6 Extreme Weather Mart

Model:

```text
top_extreme_weather_days
```

Metrics:

```text
station_id
station_name
observation_date
avg_temperature_c
max_temperature_c
max_wind_speed_mps
avg_visibility_m
temperature_rank
wind_rank
```

## 13. Data Quality Rules

### 13.1 Required Field Tests

The following fields must not be null:

```text
station_id
observation_timestamp
observation_date
station_name
```

### 13.2 Range Tests

Validation rules:

```text
latitude between -90 and 90
longitude between -180 and 180
temperature_c between -90 and 60
wind_speed_mps between 0 and 150
visibility_m >= 0
```

### 13.3 Uniqueness Tests

The following combination must be unique:

```text
station_id + observation_timestamp
```

### 13.4 Freshness Check

The pipeline must store ingestion metadata:

```text
ingested_at
source_url
object_path
```

### 13.5 Minimum Row Check

Each station-year load must have more than zero rows.

## 14. MVP Scope

The MVP includes:

* Docker Compose for PostgreSQL and Airflow.
* Python downloader from NOAA public URLs.
* Python loader into PostgreSQL.
* Airflow DAG for orchestration.
* dbt source, staging, fact, and mart models.
* dbt tests.
* Sample analytics queries.
* Project README.
* Architecture documentation.
* At least one successful end-to-end pipeline run for one station and one year.

## 15. Future Scope

Future improvements include:

* Add multiple stations.
* Add multi-year backfill.
* Add dashboard using Metabase or Apache Superset.
* Add Great Expectations for advanced validation.
* Add MinIO as a local data lake.
* Add AI Agent for natural language query.
* Add cloud deployment using AWS, GCP, or Azure.
* Add CI/CD for Python tests and dbt validation.

## 16. Success Metrics

The project is successful if:

* The Airflow DAG runs end-to-end successfully.
* Data is downloaded directly from NOAA public URLs.
* Raw files are stored in MinIO.
* Data is loaded into PostgreSQL.
* dbt run finishes successfully.
* dbt test finishes successfully.
* Analytics marts are created.
* Analytics queries return meaningful results.
* The README can be followed from setup to execution.
* The pipeline can be rerun without duplicated data.

## 17. Portfolio Acceptance Criteria

The project is ready for portfolio use if it includes:

* A clean GitHub repository.
* A clear README with project architecture and setup steps.
* Screenshot of a successful Airflow DAG run.
* Screenshot of dbt docs lineage.
* Screenshot of analytics query results.
* Explanation of the data source.
* Explanation of the data model.
* Explanation of data quality checks.
* At least three analytics queries.
* At least one successful end-to-end pipeline execution.

## 18. Recommended Repository Structure

```text
noaa-global-weather-data-warehouse/
├── airflow/
│   ├── dags/
│   │   └── noaa_global_weather_pipeline.py
│   └── plugins/
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── sources.yml
│       ├── staging/
│       │   ├── stg_noaa_global_hourly.sql
│       │   └── schema.yml
│       └── marts/
│           ├── fct_weather_hourly.sql
│           ├── mart_station_daily_weather.sql
│           ├── mart_station_data_quality.sql
│           ├── top_extreme_weather_days.sql
│           └── schema.yml
├── src/
│   ├── ingestion/
│   │   └── download_noaa_to_minio.py
│   ├── warehouse/
│   │   └── load_minio_to_postgres.py
│   └── utils/
│       ├── config.py
│       └── noaa_parser.py
├── data/
│   └── raw/
├── docs/
│   ├── 01-prd.md
│   ├── 02-technical-design.md
│   └── architecture.md
├── tests/
│   └── test_noaa_parser.py
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## 19. Example Airflow DAG Flow

DAG:

```text
noaa_global_weather_pipeline
```

Tasks:

```text
validate_source_url
download_noaa_to_minio
validate_minio_object
load_minio_to_postgres
run_dbt_models
run_dbt_tests
generate_pipeline_summary
```

Dependency:

```text
validate_source_url
>> download_noaa_to_minio
>> validate_minio_object
>> load_minio_to_postgres
>> run_dbt_models
>> run_dbt_tests
>> generate_pipeline_summary
```

## 20. Example Analytics Queries

### 20.1 Daily Weather Summary

```sql
select
    station_id,
    station_name,
    observation_date,
    observation_count,
    avg_temperature_c,
    min_temperature_c,
    max_temperature_c,
    avg_wind_speed_mps
from analytics.mart_station_daily_weather
order by observation_date desc
limit 50;
```

### 20.2 Hottest Days

```sql
select
    station_id,
    station_name,
    observation_date,
    max_temperature_c,
    avg_temperature_c
from analytics.mart_station_daily_weather
where max_temperature_c is not null
order by max_temperature_c desc
limit 20;
```

### 20.3 Data Quality Summary

```sql
select
    station_id,
    station_name,
    total_rows,
    missing_temperature_count,
    missing_wind_count,
    missing_visibility_count,
    missing_pressure_count
from analytics.mart_station_data_quality
order by total_rows desc;
```

## 21. Resume Bullet

Built an end-to-end weather data warehouse using NOAA Global Hourly public data, Apache Airflow, Python, PostgreSQL, Docker, and dbt. Implemented URL-based ingestion, MinIO raw data lake storage, batch loading, DAG orchestration, dbt warehouse modeling, data quality tests, and analytics marts for station-level daily weather analysis.
