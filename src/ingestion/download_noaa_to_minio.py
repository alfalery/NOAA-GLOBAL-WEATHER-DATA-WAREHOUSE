from __future__ import annotations

import argparse
import logging

import requests

from src.utils.config import build_noaa_object_path, build_noaa_url, get_settings
from src.utils.minio_client import ensure_bucket_exists, object_exists, upload_object


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger(__name__)


def download_noaa_to_minio(year: int, station_id: str) -> str:
    settings = get_settings()
    source_url = build_noaa_url(year, station_id)
    object_path = build_noaa_object_path(year, station_id)
    bucket = ensure_bucket_exists(settings.minio_bucket)

    if object_exists(object_path, bucket):
        LOGGER.info(
            "Skipping existing MinIO object source_url=%s bucket=%s object_path=%s status=exists",
            source_url,
            bucket,
            object_path,
        )
        return object_path

    LOGGER.info("Validating NOAA source URL: %s", source_url)
    head = requests.head(source_url, timeout=30, allow_redirects=True)
    if head.status_code == 404:
        raise FileNotFoundError(f"NOAA file not found: {source_url}")
    if head.status_code >= 400:
        raise RuntimeError(f"NOAA URL validation failed with HTTP {head.status_code}: {source_url}")

    response = requests.get(source_url, timeout=120)
    response.raise_for_status()
    file_bytes = response.content
    if not file_bytes:
        raise RuntimeError(f"Downloaded NOAA file is empty: {source_url}")

    file_size_bytes = upload_object(file_bytes, object_path, bucket)
    LOGGER.info(
        "Uploaded NOAA CSV source_url=%s bucket=%s object_path=%s file_size_bytes=%s status=success",
        source_url,
        bucket,
        object_path,
        file_size_bytes,
    )
    return object_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download NOAA Global Hourly CSV data to MinIO.")
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--station-id", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    download_noaa_to_minio(args.year, args.station_id)


if __name__ == "__main__":
    main()
