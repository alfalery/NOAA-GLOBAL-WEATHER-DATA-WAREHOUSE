from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "weather_warehouse")
    postgres_user: str = os.getenv("POSTGRES_USER", "weather_user")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "weather_password")
    noaa_base_url: str = os.getenv(
        "NOAA_BASE_URL", "https://www.ncei.noaa.gov/data/global-hourly/access"
    )
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    minio_bucket: str = os.getenv("MINIO_BUCKET", "raw-weather-data")
    minio_secure: bool = os.getenv("MINIO_SECURE", "false").lower() == "true"
    raw_data_dir: Path = Path(os.getenv("RAW_DATA_DIR", "data/raw/noaa_global_hourly"))

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def get_settings() -> Settings:
    return Settings()


def build_noaa_url(year: int | str, station_id: str, base_url: str | None = None) -> str:
    settings = get_settings()
    root = (base_url or settings.noaa_base_url).rstrip("/")
    return f"{root}/{year}/{station_id}.csv"


def build_noaa_object_path(year: int | str, station_id: str) -> str:
    return f"noaa_global_hourly/{year}/{station_id}.csv"
