from src.utils.noaa_parser import (
    parse_dew_point,
    parse_sea_level_pressure,
    parse_temperature,
    parse_visibility,
    parse_wind,
)


def test_temperature_parser() -> None:
    parsed = parse_temperature("+0230,1")
    assert parsed.celsius == 23.0
    assert parsed.quality_flag == "1"


def test_temperature_parser_handles_missing_value() -> None:
    assert parse_temperature("+9999,9").celsius is None


def test_dew_point_parser() -> None:
    parsed = parse_dew_point("-0045,1")
    assert parsed.celsius == -4.5
    assert parsed.quality_flag == "1"


def test_wind_parser() -> None:
    parsed = parse_wind("270,1,N,0036,1")
    assert parsed.direction_degree == 270
    assert parsed.direction_quality_flag == "1"
    assert parsed.type_code == "N"
    assert parsed.speed_mps == 3.6
    assert parsed.speed_quality_flag == "1"


def test_wind_parser_handles_missing_values() -> None:
    parsed = parse_wind("999,9,C,9999,9")
    assert parsed.direction_degree is None
    assert parsed.speed_mps is None


def test_visibility_parser() -> None:
    parsed = parse_visibility("016000,1,9,9")
    assert parsed.meters == 16000
    assert parsed.quality_flag == "1"


def test_visibility_parser_handles_missing_value() -> None:
    assert parse_visibility("999999,9,9,9").meters is None


def test_sea_level_pressure_parser() -> None:
    parsed = parse_sea_level_pressure("10132,1")
    assert parsed.hpa == 1013.2
    assert parsed.quality_flag == "1"


def test_sea_level_pressure_parser_handles_missing_value() -> None:
    assert parse_sea_level_pressure("99999,9").hpa is None
