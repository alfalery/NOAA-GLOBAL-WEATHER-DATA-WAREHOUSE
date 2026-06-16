from __future__ import annotations

from datetime import datetime, timedelta
import subprocess

import requests
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator

from src.ingestion.download_noaa_to_minio import download_noaa_to_minio
from src.utils.config import build_noaa_object_path, build_noaa_url, get_settings
from src.utils.minio_client import object_exists
from src.warehouse.load_minio_to_postgres import load_minio_to_postgres


DEFAULT_YEAR = 2024
DEFAULT_STATION_ID = "72503014732"


def _run_config(context) -> tuple[int, str]:
    conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
    return int(conf.get("year", DEFAULT_YEAR)), str(conf.get("station_id", DEFAULT_STATION_ID))


@dag(
    dag_id="noaa_global_weather_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},
    tags=["noaa", "weather", "dbt"],
)
def noaa_global_weather_pipeline():
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    @task
    def validate_source_url(**context) -> dict:
        year, station_id = _run_config(context)
        source_url = build_noaa_url(year, station_id)
        response = requests.head(source_url, timeout=30, allow_redirects=True)
        if response.status_code >= 400:
            raise RuntimeError(f"NOAA source URL is not available: {source_url} HTTP {response.status_code}")
        return {"year": year, "station_id": station_id, "source_url": source_url}

    @task
    def download_noaa_to_minio_task(config: dict) -> str:
        return download_noaa_to_minio(config["year"], config["station_id"])

    @task
    def validate_minio_object(config: dict) -> str:
        object_path = build_noaa_object_path(config["year"], config["station_id"])
        if not object_exists(object_path):
            raise RuntimeError(f"MinIO object is missing or empty: {object_path}")
        return object_path

    @task
    def load_minio_to_postgres_task(config: dict) -> int:
        return load_minio_to_postgres(config["year"], config["station_id"])

    @task
    def run_dbt_models() -> None:
        settings = get_settings()
        subprocess.run(
            ["dbt", "run", "--project-dir", "dbt", "--profiles-dir", "dbt"],
            check=True,
            env={**__import__("os").environ, "POSTGRES_HOST": settings.postgres_host},
        )

    @task
    def run_dbt_tests() -> None:
        settings = get_settings()
        subprocess.run(
            ["dbt", "test", "--project-dir", "dbt", "--profiles-dir", "dbt"],
            check=True,
            env={**__import__("os").environ, "POSTGRES_HOST": settings.postgres_host},
        )

    @task
    def generate_pipeline_summary(config: dict, object_path: str, inserted_rows: int) -> dict:
        return {
            "year": config["year"],
            "station_id": config["station_id"],
            "source_url": config["source_url"],
            "object_path": object_path,
            "inserted_rows": inserted_rows,
        }

    config = validate_source_url()
    downloaded = download_noaa_to_minio_task(config)
    valid_object = validate_minio_object(config)
    inserted = load_minio_to_postgres_task(config)
    dbt_run = run_dbt_models()
    dbt_test = run_dbt_tests()
    summary = generate_pipeline_summary(config, valid_object, inserted)

    start >> config >> downloaded >> valid_object >> inserted >> dbt_run >> dbt_test >> summary >> end


noaa_global_weather_pipeline()
