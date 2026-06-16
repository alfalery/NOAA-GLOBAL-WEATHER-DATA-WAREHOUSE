from __future__ import annotations

import argparse
import logging
from pathlib import Path

import requests

from src.utils.config import build_noaa_url, get_settings


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger(__name__)


def download_noaa_file(year: int, station_id: str) -> Path:
    settings = get_settings()
    source_url = build_noaa_url(year, station_id)
    output_path = settings.raw_data_dir / str(year) / f"{station_id}.csv"

    if output_path.exists() and output_path.stat().st_size > 0:
        LOGGER.info("Skipping existing file source_url=%s file_path=%s size=%s", source_url, output_path, output_path.stat().st_size)
        return output_path

    LOGGER.info("Validating NOAA source URL: %s", source_url)
    head = requests.head(source_url, timeout=30, allow_redirects=True)
    if head.status_code == 404:
        raise FileNotFoundError(f"NOAA file not found: {source_url}")
    if head.status_code >= 400:
        raise RuntimeError(f"NOAA URL validation failed with HTTP {head.status_code}: {source_url}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    LOGGER.info("Downloading NOAA file source_url=%s file_path=%s", source_url, output_path)
    with requests.get(source_url, timeout=120, stream=True) as response:
        response.raise_for_status()
        with output_path.open("wb") as file_handle:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    file_handle.write(chunk)

    file_size = output_path.stat().st_size
    if file_size == 0:
        output_path.unlink(missing_ok=True)
        raise RuntimeError(f"Downloaded NOAA file is empty: {source_url}")

    LOGGER.info("Downloaded NOAA file source_url=%s file_path=%s size=%s status=success", source_url, output_path, file_size)
    return output_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download NOAA Global Hourly CSV data.")
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--station-id", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    download_noaa_file(args.year, args.station_id)


if __name__ == "__main__":
    main()
