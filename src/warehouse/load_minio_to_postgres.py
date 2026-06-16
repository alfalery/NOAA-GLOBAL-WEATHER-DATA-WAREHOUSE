from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from io import BytesIO

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from src.utils.config import build_noaa_object_path, build_noaa_url, get_settings
from src.utils.minio_client import read_object


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger(__name__)


RAW_SCHEMA = "raw"
RAW_TABLE = "noaa_global_hourly"
RAW_SOURCE_COLUMNS = [
    "station",
    "date",
    "source",
    "latitude",
    "longitude",
    "elevation",
    "name",
    "report_type",
    "call_sign",
    "quality_control",
    "wnd",
    "cig",
    "vis",
    "tmp",
    "dew",
    "slp",
]
RAW_TABLE_COLUMNS = RAW_SOURCE_COLUMNS + [
    "ingestion_year",
    "station_id",
    "source_url",
    "object_path",
    "ingested_at",
]
CREATE_TABLE_SQL = f"""
create table if not exists {RAW_SCHEMA}.{RAW_TABLE} (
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
    ingestion_year text not null,
    station_id text not null,
    source_url text not null,
    object_path text not null,
    ingested_at timestamptz not null
)
"""
INSERT_SQL = f"""
insert into {RAW_SCHEMA}.{RAW_TABLE} (
    station, date, source, latitude, longitude, elevation, name,
    report_type, call_sign, quality_control, wnd, cig, vis, tmp, dew, slp,
    ingestion_year, station_id, source_url, object_path, ingested_at
) values %s
"""


def load_minio_to_postgres(year: int, station_id: str) -> int:
    settings = get_settings()
    object_path = build_noaa_object_path(year, station_id)
    object_bytes = read_object(object_path, settings.minio_bucket)
    if not object_bytes:
        raise RuntimeError(f"MinIO object is empty: {settings.minio_bucket}/{object_path}")

    dataframe = pd.read_csv(BytesIO(object_bytes), dtype=str)
    dataframe.columns = [column.lower() for column in dataframe.columns]
    for column in RAW_SOURCE_COLUMNS:
        if column not in dataframe.columns:
            dataframe[column] = None
    dataframe["ingestion_year"] = str(year)
    dataframe["station_id"] = station_id
    dataframe["source_url"] = build_noaa_url(year, station_id)
    dataframe["object_path"] = object_path
    dataframe["ingested_at"] = datetime.now(timezone.utc)
    dataframe = dataframe[RAW_TABLE_COLUMNS].where(pd.notna(dataframe), None)
    rows = list(dataframe.itertuples(index=False, name=None))

    connection = None
    cursor = None
    try:
        connection = _connect_postgres(settings)
        cursor = connection.cursor()
        cursor.execute(f"create schema if not exists {RAW_SCHEMA}")
        cursor.execute(CREATE_TABLE_SQL)
        cursor.execute(
            f"""
            delete from {RAW_SCHEMA}.{RAW_TABLE}
            where station_id = %s
              and ingestion_year = %s
            """,
            (station_id, str(year)),
        )
        if rows:
            execute_values(cursor, INSERT_SQL, rows, page_size=1000)
        connection.commit()
    except Exception:
        if connection is not None:
            connection.rollback()
        raise
    finally:
        if cursor is not None:
            cursor.close()
        if connection is not None:
            connection.close()

    LOGGER.info(
        "Loaded NOAA rows bucket=%s object_path=%s station_id=%s year=%s row_count=%s",
        settings.minio_bucket,
        object_path,
        station_id,
        year,
        len(dataframe),
    )
    return len(dataframe)


def _connect_postgres(settings):
    return psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load NOAA Global Hourly CSV data from MinIO into PostgreSQL.")
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--station-id", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    load_minio_to_postgres(args.year, args.station_id)


if __name__ == "__main__":
    main()
