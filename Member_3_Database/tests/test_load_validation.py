"""CSV / DataFrame validation (pure Python, no database)."""
import pandas as pd
import pytest

from src.load_weather import (EXPECTED_COLUMNS, WeatherCsvValidationError,
                              validate_weather_dataframe)

CITIES = {"cairo", "aswan"}


def make_df(**overrides):
    rows = []
    for city_key, city in (("cairo", "Cairo"), ("aswan", "Aswan")):
        for hour in range(3):
            rows.append({
                "city": city, "city_key": city_key,
                "recorded_at": f"2026-10-21T0{hour}:00:00+00:00",
                "temperature_celsius": 25.5, "relative_humidity_pct": 40.0,
                "precipitation_mm": 0.0, "wind_speed_kmh": 12.3, "weather_code": 1,
                "extracted_at": "2026-11-20T10:00:00+00:00",
            })
    df = pd.DataFrame(rows)
    for key, value in overrides.items():
        df[key] = value
    return df


def test_valid_dataframe_passes_and_is_normalised():
    out = validate_weather_dataframe(make_df(), CITIES)
    assert list(out.columns) == EXPECTED_COLUMNS
    assert str(out["recorded_at"].dt.tz) == "UTC"
    assert out["weather_code"].dtype.kind == "i"
    assert len(out) == 6


def test_extra_columns_are_dropped():
    df = make_df()
    df["junk"] = 1
    assert "junk" not in validate_weather_dataframe(df, CITIES).columns


def test_missing_column_rejected():
    with pytest.raises(WeatherCsvValidationError, match="Missing columns"):
        validate_weather_dataframe(make_df().drop(columns=["wind_speed_kmh"]), CITIES)


def test_empty_rejected():
    with pytest.raises(WeatherCsvValidationError, match="no rows"):
        validate_weather_dataframe(make_df().iloc[0:0], CITIES)


def test_missing_values_rejected():
    df = make_df()
    df.loc[0, "temperature_celsius"] = None
    with pytest.raises(WeatherCsvValidationError, match="missing values"):
        validate_weather_dataframe(df, CITIES)


def test_duplicates_rejected():
    df = pd.concat([make_df(), make_df().iloc[[0]]], ignore_index=True)
    with pytest.raises(WeatherCsvValidationError, match="duplicate"):
        validate_weather_dataframe(df, CITIES)


def test_unknown_city_rejected():
    with pytest.raises(WeatherCsvValidationError, match="Unknown cities"):
        validate_weather_dataframe(make_df(), {"cairo"})


@pytest.mark.parametrize("column,value", [
    ("relative_humidity_pct", 101), ("relative_humidity_pct", -1),
    ("precipitation_mm", -0.1), ("wind_speed_kmh", -5),
    ("weather_code", 100), ("temperature_celsius", 99),
])
def test_out_of_range_rejected(column, value):
    df = make_df()
    df.loc[0, column] = value
    with pytest.raises(WeatherCsvValidationError, match="outside"):
        validate_weather_dataframe(df, CITIES)


def test_fractional_weather_code_rejected():
    df = make_df()
    df["weather_code"] = df["weather_code"].astype(float)
    df.loc[0, "weather_code"] = 1.5
    with pytest.raises(WeatherCsvValidationError, match="whole numbers"):
        validate_weather_dataframe(df, CITIES)


def test_non_numeric_rejected():
    df = make_df()
    df["temperature_celsius"] = df["temperature_celsius"].astype(object)
    df.loc[0, "temperature_celsius"] = "warm"
    with pytest.raises(WeatherCsvValidationError, match="numeric"):
        validate_weather_dataframe(df, CITIES)


def test_naive_timestamps_rejected_by_default_and_allowed_explicitly():
    df = make_df(recorded_at=[f"2026-10-21 0{h}:00:00" for h in (0, 1, 2, 0, 1, 2)])
    with pytest.raises(WeatherCsvValidationError, match="without a timezone"):
        validate_weather_dataframe(df, CITIES)
    out = validate_weather_dataframe(df, CITIES, assume_utc=True)
    assert str(out["recorded_at"].dt.tz) == "UTC"


def test_offsets_are_converted_to_utc():
    df = make_df(recorded_at=[f"2026-10-21T02:00:0{i}+02:00" for i in range(6)])
    out = validate_weather_dataframe(df, CITIES)
    assert out["recorded_at"].iloc[0].hour == 0  # 02:00+02:00 == 00:00Z


def test_subsecond_precision_floored_to_whole_seconds():
    df = make_df(recorded_at=[f"2026-10-21T00:00:0{i}.987+00:00" for i in range(6)])
    out = validate_weather_dataframe(df, CITIES)
    assert (out["recorded_at"].dt.microsecond == 0).all()


def test_whitespace_in_city_key_is_stripped():
    df = make_df()
    df["city_key"] = " " + df["city_key"] + " "
    assert set(validate_weather_dataframe(df, CITIES)["city_key"]) == CITIES


def test_garbage_timestamp_rejected():
    df = make_df(recorded_at=["not-a-date+00:00"] * 6)
    with pytest.raises(WeatherCsvValidationError):
        validate_weather_dataframe(df, CITIES)
