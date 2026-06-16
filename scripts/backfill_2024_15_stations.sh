#!/usr/bin/env bash

set -uo pipefail

YEAR=2024
STATIONS=(
  "72503014732"
  "74486094789"
  "72502014734"
  "72509014739"
  "72408013739"
  "72405013743"
  "72219013874"
  "72202012839"
  "72530094846"
  "72259003927"
  "72565003017"
  "72295023174"
  "72494023234"
  "72793024233"
  "72386023169"
)

successful_stations=()
failed_stations=()

echo "Starting NOAA backfill for ${#STATIONS[@]} stations, year ${YEAR}"
echo

for station in "${STATIONS[@]}"; do
  echo "============================================================"
  echo "Station ${station}: downloading NOAA ${YEAR} CSV to MinIO"

  if ! docker compose exec airflow-webserver python -m src.ingestion.download_noaa_to_minio --year "$YEAR" --station-id "$station"; then
    echo "Station ${station}: download failed"
    failed_stations+=("$station")
    echo
    continue
  fi

  echo "Station ${station}: loading MinIO CSV to PostgreSQL raw table"
  if ! docker compose exec airflow-webserver python -m src.warehouse.load_minio_to_postgres --year "$YEAR" --station-id "$station"; then
    echo "Station ${station}: load failed"
    failed_stations+=("$station")
    echo
    continue
  fi

  echo "Station ${station}: completed successfully"
  successful_stations+=("$station")
  echo
done

echo "============================================================"
echo "NOAA ${YEAR} backfill summary"
echo "Total stations: ${#STATIONS[@]}"
echo "Successful stations: ${#successful_stations[@]}"
printf '  %s\n' "${successful_stations[@]:-none}"
echo "Failed stations: ${#failed_stations[@]}"
printf '  %s\n' "${failed_stations[@]:-none}"

if [ "${#failed_stations[@]}" -gt 0 ]; then
  exit 1
fi
