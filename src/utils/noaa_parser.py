from __future__ import annotations

from dataclasses import dataclass


MISSING_NUMERIC_VALUES = {"", "999", "9999", "99999", "999999", "+9999", "-9999"}


def _clean(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _parse_scaled_number(raw: str, scale: float = 10.0) -> float | None:
    value = _clean(raw)
    if value in MISSING_NUMERIC_VALUES:
        return None
    try:
        return int(value) / scale
    except ValueError:
        return None


@dataclass(frozen=True)
class Temperature:
    celsius: float | None
    quality_flag: str | None


@dataclass(frozen=True)
class Wind:
    direction_degree: int | None
    direction_quality_flag: str | None
    type_code: str | None
    speed_mps: float | None
    speed_quality_flag: str | None


@dataclass(frozen=True)
class Visibility:
    meters: int | None
    quality_flag: str | None


@dataclass(frozen=True)
class SeaLevelPressure:
    hpa: float | None
    quality_flag: str | None


def parse_temperature(value: object) -> Temperature:
    parts = _clean(value).split(",")
    raw_temp = parts[0] if parts else ""
    quality = parts[1] if len(parts) > 1 else None
    return Temperature(celsius=_parse_scaled_number(raw_temp), quality_flag=quality)


def parse_dew_point(value: object) -> Temperature:
    parsed = parse_temperature(value)
    return Temperature(celsius=parsed.celsius, quality_flag=parsed.quality_flag)


def parse_wind(value: object) -> Wind:
    parts = _clean(value).split(",")
    direction = parts[0] if len(parts) > 0 else ""
    speed = parts[3] if len(parts) > 3 else ""
    direction_degree = None if direction in MISSING_NUMERIC_VALUES else _safe_int(direction)
    return Wind(
        direction_degree=direction_degree,
        direction_quality_flag=parts[1] if len(parts) > 1 else None,
        type_code=parts[2] if len(parts) > 2 else None,
        speed_mps=_parse_scaled_number(speed),
        speed_quality_flag=parts[4] if len(parts) > 4 else None,
    )


def parse_visibility(value: object) -> Visibility:
    parts = _clean(value).split(",")
    raw_visibility = parts[0] if parts else ""
    visibility = None if raw_visibility in MISSING_NUMERIC_VALUES else _safe_int(raw_visibility)
    return Visibility(meters=visibility, quality_flag=parts[1] if len(parts) > 1 else None)


def parse_sea_level_pressure(value: object) -> SeaLevelPressure:
    parts = _clean(value).split(",")
    raw_pressure = parts[0] if parts else ""
    return SeaLevelPressure(
        hpa=_parse_scaled_number(raw_pressure),
        quality_flag=parts[1] if len(parts) > 1 else None,
    )


def _safe_int(value: str) -> int | None:
    try:
        return int(value)
    except ValueError:
        return None
