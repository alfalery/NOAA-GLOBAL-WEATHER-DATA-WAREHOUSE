# Technical Design Document: NOAA Global Weather Data Warehouse

## 1. Document Overview

This document describes the technical design for the NOAA Global Weather Data Warehouse project.

The project builds an end-to-end data engineering pipeline that downloads NOAA Global Hourly weather data from public URLs, stores raw files in MinIO as a local S3-compatible raw data lake, loads data into PostgreSQL, transforms data using dbt, and orchestrates the workflow using Apache Airflow.

## 2. System Objectives

The system must:

* Download NOAA Global Hourly CSV files from public URLs.
* Store source files in MinIO object storage.
* Validate downloaded files before loading.
* Load raw weather data into PostgreSQL.
* Transform raw data into staging, fact, and mart tables using dbt.
* Run dbt tests for data quality validation.
* Orchestrate the full pipeline with Apache Airflow.
* Support rerun and backfill without creating duplicated data.
* Provide analytics-ready weather tables.

## 3. High-Level Architecture

```text
NOAA Public URL
        |
        v
Apache Airflow DAG
        |
        v
Python Ingestion Script
        |
        v
MinIO Raw Data Lake
        |
        v
Python Loader Script
        |
        v
PostgreSQL Raw Schema
        |
        v
dbt Staging Models
        |
        v
dbt Fact and Mart Models
        |
        v
Analytics Queries / Dashboard
```

## 4. Technology Stack

| Component      | Tool               | Purpose                              |
| -------------- | ------------------ | ------------------------------------ |
| Orchestration  | Apache Airflow     | Schedule and monitor pipeline tasks  |
| Ingestion      | Python             | Download NOAA CSV files from URL     |
| Storage        | MinIO              | Store raw source files as objects    |
| Warehouse      | PostgreSQL         | Store raw, staging, and mart tables  |
| Transformation | dbt                | Build staging, fact, and mart models |
| Data Quality   | dbt tests          | Validate model-level data quality    |
| Environment    | Docker Compose     | Run services locally                 |
| Testing        | Pytest             | Test parsing and helper functions    |
| Documentation  | Markdown, dbt docs | Explain project and data lineage     |

## 5. Source Data Design

### 5.1 Source System

The source system is NOAA Global Hourly.

URL pattern:

```text
https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{station_id}.csv
```

Example:

```text
https://www.ncei.noaa.gov/data/global-hourly/access/2024/72503014732.csv
```

### 5.2 Source File Format

Format:

```text
CSV
```

One file contains hourly weather observations for one station in one year.

### 5.3 Main Source Columns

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

### 5.4 Encoded NOAA Fields

Some columns use encoded values.

Example:

```text
TMP = +0230,1
```

Parsed result:

```text
temperature_c = 23.0
temperature_quality_flag = 1
```

Example:

```text
WND = 270,1,N,0036,1
```

Parsed result:

```text
wind_direction_degree = 270
wind_direction_quality_flag = 1
wind_type_code = N
wind_speed_mps = 3.6
wind_speed_quality_flag = 1
```

## 6. Repository Structure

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
│       ├── minio_client.py
│       └── noaa_parser.py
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

## 7. Environment Configuration

### 7.1 Environment Variables

File:

```text
.env
```

Required variables:

```text
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=weather_warehouse
POSTGRES_USER=weather_user
POSTGRES_PASSWORD=weather_password

AIRFLOW_UID=50000

NOAA_BASE_URL=https://www.ncei.noaa.gov/data/global-hourly/access

MINIO_ENDPOINT=minio:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=raw-weather-data
MINIO_SECURE=false

DBT_PROJECT_DIR=dbt
DBT_PROFILES_DIR=dbt
```

### 7.2 Docker Services

The project uses Docker Compose to run:

```text
postgres
minio
airflow-webserver
airflow-scheduler
airflow-init
```

## 8. Data Storage Design

### 8.1 MinIO Raw Data Lake

Raw files are stored in MinIO, which provides local S3-compatible object storage.

Bucket:

```text
raw-weather-data
```

Object path format:

```text
noaa_global_hourly/{year}/{station_id}.csv
```

Purpose:

* Preserve the original NOAA file.
* Allow reproducible loading.
* Help debugging when pipeline failures happen.

### 8.2 PostgreSQL Schemas

The warehouse uses three schemas:

```text
raw
staging
analytics
```

Schema responsibilities:

| Schema    | Responsibility                            |
| --------- | ----------------------------------------- |
| raw       | Store source data with minimal changes    |
| staging   | Clean, parse, and standardize source data |
| analytics | Store fact and mart models for analysis   |

## 9. Raw Table Design

Table:

```text
raw.noaa_global_hourly
```

Purpose:

* Store NOAA CSV data with source structure.
* Keep encoded fields before parsing.
* Add ingestion metadata.

Recommended columns:

```sql
create schema if not exists raw;

create table if not exists raw.noaa_global_hourly (
    station text,
    date text,
    source text,
    latitude text,
    longitude text,
    elevation text,
    name text,
    report_type text,
    call_sign text,
    quality_control text,
    wnd text,
    cig text,
    vis text,
    tmp text,
    dew text,
    slp text,

    ingestion_year integer,
    station_id text,
    source_url text,
    object_path text,
    ingested_at timestamp default current_timestamp
);
```

### 9.1 Raw Load Idempotency

Before loading a station-year batch, delete existing rows for that batch.

```sql
delete from raw.noaa_global_hourly
where station_id = :station_id
  and ingestion_year = :year;
```

Then insert the new batch.

This makes the pipeline safe to rerun.

## 10. NOAA Parser Design

The parser handles encoded NOAA fields.

### 10.1 Temperature Parser

Input:

```text
+0230,1
```

Output:

```text
temperature_c = 23.0
temperature_quality_flag = 1
```

Rules:

* Split by comma.
* First value is temperature multiplied by 10.
* Divide by 10.
* Missing values such as `+9999` should become `null`.

### 10.2 Dew Point Parser

Input:

```text
+0180,1
```

Output:

```text
dew_point_c = 18.0
dew_point_quality_flag = 1
```

Rules are similar to temperature parsing.

### 10.3 Wind Parser

Input:

```text
270,1,N,0036,1
```

Output:

```text
wind_direction_degree = 270
wind_direction_quality_flag = 1
wind_type_code = N
wind_speed_mps = 3.6
wind_speed_quality_flag = 1
```

Rules:

* Split by comma.
* Direction value `999` should become `null`.
* Speed value `9999` should become `null`.
* Wind speed is divided by 10.

### 10.4 Visibility Parser

Input:

```text
016000,1,9,9
```

Output:

```text
visibility_m = 16000
visibility_quality_flag = 1
```

Rules:

* First value is visibility in meters.
* Missing value `999999` should become `null`.

### 10.5 Sea Level Pressure Parser

Input:

```text
10132,1
```

Output:

```text
sea_level_pressure_hpa = 1013.2
sea_level_pressure_quality_flag = 1
```

Rules:

* First value is pressure multiplied by 10.
* Divide by 10.
* Missing value `99999` should become `null`.

## 11. Ingestion Design

Script:

```text
src/ingestion/download_noaa_to_minio.py
```

### 11.1 CLI Interface

Expected command:

```bash
python -m src.ingestion.download_noaa_to_minio \
  --year 2024 \
  --station-id 72503014732
```

### 11.2 Responsibilities

The downloader must:

* Build the NOAA source URL.
* Validate the URL using HTTP status code.
* Download the CSV file.
* Save the file into MinIO.
* Avoid re-downloading valid existing files.
* Return metadata for Airflow.

### 11.3 Download Logic

Pseudo-flow:

```text
read year and station_id
build source_url
send HEAD or GET request
if response is not 200:
    raise error
create raw folder if not exists
download file
ensure MinIO bucket exists
upload object to noaa_global_hourly/{year}/{station_id}.csv
validate file size
return object path
```

### 11.4 File Validation

Minimum validation:

* MinIO object exists.
* Object size is greater than 0.
* File has CSV header.
* Required columns exist.
* File has more than 0 data rows.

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

## 12. Loader Design

Script:

```text
src/warehouse/load_minio_to_postgres.py
```

### 12.1 CLI Interface

Expected command:

```bash
python -m src.warehouse.load_minio_to_postgres \
  --year 2024 \
  --station-id 72503014732
```

### 12.2 Responsibilities

The loader must:

* Read the raw CSV object from MinIO.
* Standardize column names for raw loading.
* Add ingestion metadata.
* Connect to PostgreSQL.
* Create raw schema and raw table if missing.
* Delete existing batch for the same station-year.
* Insert the new batch.
* Log inserted row count.

### 12.3 Batch Metadata

Each loaded row should include:

```text
ingestion_year
station_id
source_url
object_path
ingested_at
```

## 13. dbt Design

### 13.1 dbt Project Configuration

File:

```text
dbt/dbt_project.yml
```

Recommended configuration:

```yaml
name: noaa_weather_warehouse
version: '1.0.0'
config-version: 2

profile: noaa_weather_warehouse

model-paths: ["models"]

models:
  noaa_weather_warehouse:
    staging:
      +schema: staging
      +materialized: view
    marts:
      +schema: analytics
      +materialized: table
```

### 13.2 dbt Source

File:

```text
dbt/models/sources.yml
```

Source definition:

```yaml
version: 2

sources:
  - name: raw
    schema: raw
    tables:
      - name: noaa_global_hourly
        description: Raw NOAA Global Hourly weather observations loaded from public CSV URLs.
```

## 14. dbt Staging Model

Model:

```text
dbt/models/staging/stg_noaa_global_hourly.sql
```

Purpose:

* Rename raw columns.
* Convert timestamps.
* Convert numeric fields.
* Parse encoded NOAA fields.
* Remove invalid timestamps.

Output columns:

```text
station_id
station_name
observation_timestamp
observation_date
latitude
longitude
elevation
report_type
quality_control
temperature_c
dew_point_c
wind_direction_degree
wind_speed_mps
visibility_m
sea_level_pressure_hpa
source_url
object_path
ingested_at
```

Note:

Parsing can be done in SQL for portfolio clarity, or in Python for cleaner reusable logic.

Recommended MVP approach:

```text
Use SQL parsing in dbt staging models.
```

Reason:

* Easy to inspect.
* Easy to document with dbt docs.
* Shows SQL transformation skill.

## 15. dbt Fact Model

Model:

```text
dbt/models/marts/fct_weather_hourly.sql
```

Grain:

```text
1 row = 1 station + 1 observation timestamp
```

Purpose:

* Store cleaned hourly weather observations.
* Serve as the base fact table for daily marts.

Recommended fields:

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
source_url
ingested_at
```

Uniqueness rule:

```text
station_id + observation_timestamp
```

## 16. dbt Mart Models

### 16.1 Daily Weather Mart

Model:

```text
dbt/models/marts/mart_station_daily_weather.sql
```

Grain:

```text
1 row = 1 station + 1 observation_date
```

Metrics:

```text
observation_count
avg_temperature_c
min_temperature_c
max_temperature_c
avg_dew_point_c
min_dew_point_c
max_dew_point_c
avg_wind_speed_mps
max_wind_speed_mps
avg_visibility_m
min_visibility_m
avg_sea_level_pressure_hpa
min_sea_level_pressure_hpa
max_sea_level_pressure_hpa
```

### 16.2 Data Quality Mart

Model:

```text
dbt/models/marts/mart_station_data_quality.sql
```

Grain:

```text
1 row = 1 station
```

Metrics:

```text
total_rows
total_observation_days
missing_temperature_count
missing_dew_point_count
missing_wind_speed_count
missing_visibility_count
missing_pressure_count
first_observation_timestamp
last_observation_timestamp
latest_ingested_at
```

### 16.3 Extreme Weather Mart

Model:

```text
dbt/models/marts/top_extreme_weather_days.sql
```

Purpose:

* Identify hottest days.
* Identify highest wind speed days.
* Identify low visibility days.
* Rank extreme events per station and globally.

Recommended metrics:

```text
station_id
station_name
observation_date
avg_temperature_c
max_temperature_c
max_wind_speed_mps
min_visibility_m
temperature_rank
wind_rank
low_visibility_rank
```

## 17. dbt Data Tests

### 17.1 Generic Tests

Required tests:

```yaml
version: 2

models:
  - name: fct_weather_hourly
    columns:
      - name: station_id
        tests:
          - not_null
      - name: observation_timestamp
        tests:
          - not_null
      - name: observation_date
        tests:
          - not_null
```

### 17.2 Uniqueness Test

Use `dbt_utils.unique_combination_of_columns`.

```yaml
models:
  - name: fct_weather_hourly
    tests:
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns:
            - station_id
            - observation_timestamp
```

### 17.3 Range Tests

Recommended custom tests:

```text
temperature_c between -90 and 60
latitude between -90 and 90
longitude between -180 and 180
wind_speed_mps between 0 and 150
visibility_m >= 0
sea_level_pressure_hpa between 800 and 1100
```

## 18. Airflow DAG Design

DAG file:

```text
airflow/dags/noaa_global_weather_pipeline.py
```

DAG name:

```text
noaa_global_weather_pipeline
```

Schedule:

```text
@daily
```

Default parameters:

```python
DEFAULT_YEAR = 2024
DEFAULT_STATION_ID = "72503014732"
```

### 18.1 Task Flow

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

### 18.2 Operators

Recommended operators:

| Task                      | Operator                       |
| ------------------------- | ------------------------------ |
| start                     | EmptyOperator                  |
| validate_source_url       | PythonOperator                 |
| download_noaa_to_minio    | PythonOperator                 |
| validate_minio_object     | PythonOperator                 |
| load_minio_to_postgres    | PythonOperator                 |
| run_dbt_models            | BashOperator                   |
| run_dbt_tests             | BashOperator                   |
| generate_pipeline_summary | PythonOperator                 |
| end                       | EmptyOperator                  |

### 18.3 DAG Dependency

```python
start >> validate_source_url >> download_noaa_to_minio
download_noaa_to_minio >> validate_minio_object
validate_minio_object >> load_minio_to_postgres
load_minio_to_postgres >> run_dbt_models
run_dbt_models >> run_dbt_tests
run_dbt_tests >> generate_pipeline_summary
generate_pipeline_summary >> end
```

### 18.4 Retry Policy

Recommended retry configuration:

```python
retries=2
retry_delay=timedelta(minutes=3)
```

### 18.5 Airflow Parameters

The DAG should support manual run configuration.

Example JSON config:

```json
{
  "year": 2024,
  "station_id": "72503014732"
}
```

Airflow should read values from `dag_run.conf`.

Fallback values:

```text
year = 2024
station_id = 72503014732
```

## 19. Backfill Design

Backfill can be handled using Airflow manual runs or a separate script.

### 19.1 MVP Backfill

For MVP:

```text
Run the DAG manually for different station_id and year values.
```

### 19.2 Future Backfill

Future improvement:

```text
Create dynamic task mapping for multiple station-year combinations.
```

Example station-year list:

```json
[
  {"year": 2022, "station_id": "72503014732"},
  {"year": 2023, "station_id": "72503014732"},
  {"year": 2024, "station_id": "72503014732"}
]
```

## 20. Error Handling Design

### 20.1 Source URL Error

If source URL returns non-200 status:

```text
Fail validate_source_url task.
```

### 20.2 Download Error

If download fails:

```text
Retry task based on Airflow retry policy.
```

### 20.3 File Validation Error

If file is empty or required columns are missing:

```text
Fail validate_minio_object task.
```

### 20.4 Load Error

If PostgreSQL load fails:

```text
Fail load_minio_to_postgres task.
```

### 20.5 dbt Test Error

If dbt tests fail:

```text
Fail run_dbt_tests task.
```

This makes data quality failure visible in Airflow.

## 21. Logging Design

Each script should log:

```text
source_url
object_path
station_id
year
file_size_bytes
row_count
inserted_row_count
started_at
finished_at
duration_seconds
status
```

Recommended Python logging format:

```text
%(asctime)s | %(levelname)s | %(name)s | %(message)s
```

## 22. Security Design

Security rules:

* Do not hardcode database passwords.
* Use `.env` for local secrets.
* Do not commit `.env`.
* Do not commit raw data files.
* Use read-only analytics queries for dashboards.
* Use separate schemas to isolate raw, staging, and analytics layers.

`.gitignore` must include:

```text
.env
data/raw/
logs/
__pycache__/
.pytest_cache/
target/
dbt/target/
dbt/logs/
```

## 23. Performance Design

MVP performance strategy:

* Process one station-year file at a time.
* Use batch loading with pandas chunks if needed.
* Use table-level rebuild for dbt marts.
* Add indexes on common query keys.

Recommended indexes:

```sql
create index if not exists idx_raw_noaa_station_year
on raw.noaa_global_hourly (station_id, ingestion_year);

create index if not exists idx_fct_weather_station_timestamp
on analytics.fct_weather_hourly (station_id, observation_timestamp);

create index if not exists idx_mart_daily_station_date
on analytics.mart_station_daily_weather (station_id, observation_date);
```

Future performance improvements:

* Use partitioned tables.
* Use incremental dbt models.
* Use DuckDB or Spark for larger local processing.
* Use cloud warehouse for production-scale workloads.

## 24. Analytics Query Design

### 24.1 Daily Weather Summary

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

### 24.2 Hottest Days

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

### 24.3 Data Quality Summary

```sql
select
    station_id,
    station_name,
    total_rows,
    total_observation_days,
    missing_temperature_count,
    missing_wind_speed_count,
    missing_visibility_count,
    missing_pressure_count
from analytics.mart_station_data_quality
order by total_rows desc;
```

### 24.4 Extreme Weather Days

```sql
select
    station_id,
    station_name,
    observation_date,
    max_temperature_c,
    max_wind_speed_mps,
    min_visibility_m,
    temperature_rank,
    wind_rank,
    low_visibility_rank
from analytics.top_extreme_weather_days
order by temperature_rank
limit 20;
```

## 25. Testing Design

### 25.1 Unit Tests

Use Pytest for parser functions.

Test file:

```text
tests/test_noaa_parser.py
```

Example test cases:

```text
parse temperature +0230,1 -> 23.0
parse temperature +9999,9 -> null
parse wind 270,1,N,0036,1 -> 270 and 3.6
parse visibility 016000,1,9,9 -> 16000
parse pressure 10132,1 -> 1013.2
```

### 25.2 Integration Tests

Integration checks:

* Download script can save a NOAA file.
* Loader can insert rows into PostgreSQL.
* dbt run can create models.
* dbt test can validate models.
* Airflow DAG can complete successfully.

## 26. CI/CD Design

Use GitHub Actions for basic validation.

Workflow file:

```text
.github/workflows/ci.yml
```

Recommended checks:

```text
install dependencies
run pytest
run ruff or flake8
validate dbt project
```

For MVP, CI does not need to run PostgreSQL or Airflow.

Future CI improvements:

```text
run PostgreSQL service in GitHub Actions
run dbt debug
run dbt compile
run integration tests
```

## 27. Local Development Commands

### 27.1 Start Services

```bash
docker compose up -d
```

### 27.2 Download NOAA File

```bash
python -m src.ingestion.download_noaa_to_minio \
  --year 2024 \
  --station-id 72503014732
```

### 27.3 Load Raw Data

```bash
python -m src.warehouse.load_minio_to_postgres \
  --year 2024 \
  --station-id 72503014732
```

### 27.4 Run dbt

```bash
cd dbt
DBT_PROFILES_DIR=. dbt debug
DBT_PROFILES_DIR=. dbt run
DBT_PROFILES_DIR=. dbt test
DBT_PROFILES_DIR=. dbt docs generate
DBT_PROFILES_DIR=. dbt docs serve --port 8088
```

### 27.5 Open Airflow

```text
http://localhost:8080
```

## 28. Delivery Milestones

### Milestone 1: Project Skeleton

Deliverables:

```text
folder structure
docker-compose.yml
.env.example
requirements.txt
README.md
docs/01-prd.md
docs/02-technical-design.md
```

### Milestone 2: Ingestion and Loading

Deliverables:

```text
download_noaa_to_minio.py
load_minio_to_postgres.py
raw table creation
MinIO raw data lake
```

### Milestone 3: dbt Modeling

Deliverables:

```text
sources.yml
stg_noaa_global_hourly.sql
fct_weather_hourly.sql
mart_station_daily_weather.sql
mart_station_data_quality.sql
top_extreme_weather_days.sql
schema.yml tests
```

### Milestone 4: Airflow Orchestration

Deliverables:

```text
noaa_global_weather_pipeline.py
DAG task dependencies
manual DAG run support
retry policy
pipeline summary
```

### Milestone 5: Portfolio Readiness

Deliverables:

```text
README screenshots
Airflow DAG success screenshot
dbt docs lineage screenshot
analytics query result screenshot
resume bullet
architecture diagram
```

## 29. Risks and Mitigations

| Risk                         | Impact                  | Mitigation                          |
| ---------------------------- | ----------------------- | ----------------------------------- |
| NOAA URL unavailable         | Pipeline fails          | Validate source URL before download |
| File format changes          | Parser fails            | Validate required columns           |
| Large files slow loading     | Long runtime            | Use chunked loading                 |
| Duplicate rows after rerun   | Incorrect analytics     | Use idempotent delete and reload    |
| dbt tests fail               | Pipeline stops          | Keep tests visible in Airflow       |
| Local machine resource limit | Slow Docker environment | Process one station-year at a time  |

## 30. Final Design Decision

The MVP will use the following design:

```text
Airflow for orchestration
Python for URL ingestion and raw loading
MinIO for raw data lake storage
PostgreSQL for warehouse
dbt for transformation and data quality
Docker Compose for local reproducibility
```

This design is practical for a portfolio project and uses tools commonly found in data engineering roles.
