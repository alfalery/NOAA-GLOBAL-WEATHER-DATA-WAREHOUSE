from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from src.utils.config import build_noaa_url, get_settings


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


def load_file_to_postgres(year: int, station_id: str) -> int:
    settings = get_settings()
    file_path = settings.raw_data_dir / str(year) / f"{station_id}.csv"
    if not file_path.exists() or file_path.stat().st_size == 0:
        raise FileNotFoundError(f"Downloaded NOAA file does not exist or is empty: {file_path}")

    dataframe = pd.read_csv(file_path, dtype=str, keep_default_na=False)
    dataframe.columns = [column.lower() for column in dataframe.columns]
    for column in RAW_SOURCE_COLUMNS:
        if column not in dataframe.columns:
            dataframe[column] = ""
    dataframe = dataframe[RAW_SOURCE_COLUMNS].copy()
    dataframe["ingestion_year"] = str(year)
    dataframe["station_id"] = station_id
    dataframe["source_url"] = build_noaa_url(year, station_id)
    dataframe["file_name"] = file_path.name
    dataframe["ingested_at"] = datetime.now(timezone.utc)

    engine = create_engine(settings.sqlalchemy_url)
    with engine.begin() as connection:
        connection.execute(text(f"create schema if not exists {RAW_SCHEMA}"))
        _create_raw_table(connection)
        connection.execute(
            text(
                f"""
                delete from {RAW_SCHEMA}.{RAW_TABLE}
                where station_id = :station_id and ingestion_year = :ingestion_year
                """
            ),
            {"station_id": station_id, "ingestion_year": str(year)},
        )
        dataframe.to_sql(
            RAW_TABLE,
            connection,
            schema=RAW_SCHEMA,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=1000,
        )

    LOGGER.info("Loaded NOAA rows file_path=%s station_id=%s year=%s row_count=%s", file_path, station_id, year, len(dataframe))
    return len(dataframe)


def _create_raw_table(connection) -> None:
    connection.execute(
        text(
            f"""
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
                file_name text not null,
                ingested_at timestamptz not null
            )
            """
        )
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load NOAA Global Hourly CSV data into PostgreSQL.")
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--station-id", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    load_file_to_postgres(args.year, args.station_id)


if __name__ == "__main__":
    main()
