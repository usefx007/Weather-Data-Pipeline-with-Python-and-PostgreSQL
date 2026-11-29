"""CSV validation and loading into ``dbo.staging_weather``.

Pure validation lives in :func:`validate_weather_dataframe` (no database needed);
:func:`validate_weather_csv` adds the CSV read and the city lookup.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable, Optional, Set

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Connection

from src.database import acquire_pipeline_lock, transaction

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "city",
    "city_key",
    "recorded_at",
    "temperature_celsius",
    "relative_humidity_pct",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
    "extracted_at",
]

NUMERIC_COLUMNS = [
    "temperature_celsius",
    "relative_humidity_pct",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
]

# (min, max) inclusive; None = unbounded. Mirrors the CHECK constraints on
# weather_clean (humidity 0-100, precipitation >= 0, wind >= 0, code 0-99) and
# adds a physical sanity range for temperature that also fits DECIMAL(5,2).
VALUE_RANGES = {
    "temperature_celsius": (-90.0, 60.0),
    "relative_humidity_pct": (0.0, 100.0),
    "precipitation_mm": (0.0, 9999.0),
    "wind_speed_kmh": (0.0, 9999.0),
    "weather_code": (0, 99),
}

_TZ_SUFFIX = r"(?:Z|[+-]\d{2}:\d{2}|[+-]\d{4})$"


class WeatherCsvValidationError(ValueError):
    """The input file/DataFrame violates the staging contract."""


def _parse_timestamps(series: pd.Series, column: str, assume_utc: bool) -> pd.Series:
    """Parse to UTC. Timezone-naive values are rejected unless assume_utc=True."""
    if pd.api.types.is_datetime64_any_dtype(series):
        is_naive = getattr(series.dt, "tz", None) is None
    else:
        text_values = series.astype(str).str.strip()
        is_naive = not text_values.str.contains(_TZ_SUFFIX, regex=True).all()
        series = text_values
    if is_naive and not assume_utc:
        raise WeatherCsvValidationError(
            f"Column '{column}' contains timestamps without a timezone offset. "
            "Pass assume_utc=True only if the source is guaranteed to be UTC."
        )
    try:
        parsed = pd.to_datetime(series, utc=True, errors="raise", format="mixed")
    except (ValueError, TypeError) as exc:
        raise WeatherCsvValidationError(f"Column '{column}' has unparseable timestamps: {exc}") from exc
    # DATETIMEOFFSET(0) stores whole seconds.
    return parsed.dt.floor("s")


def validate_weather_dataframe(
    df: pd.DataFrame,
    known_city_keys: Iterable[str],
    assume_utc: bool = False,
) -> pd.DataFrame:
    """Validate and normalise a staging DataFrame; returns a cleaned copy."""
    missing = sorted(set(EXPECTED_COLUMNS) - set(df.columns))
    if missing:
        raise WeatherCsvValidationError(f"Missing columns: {missing}")

    df = df[EXPECTED_COLUMNS].copy()
    if df.empty:
        raise WeatherCsvValidationError("Dataset contains no rows.")

    null_counts = df.isna().sum()
    null_counts = null_counts[null_counts > 0]
    if not null_counts.empty:
        raise WeatherCsvValidationError(
            f"Dataset contains missing values: {null_counts.to_dict()}"
        )

    for column in ("city", "city_key"):
        df[column] = df[column].astype(str).str.strip()
        if (df[column] == "").any():
            raise WeatherCsvValidationError(f"Column '{column}' contains empty values.")

    df["recorded_at"] = _parse_timestamps(df["recorded_at"], "recorded_at", assume_utc)
    df["extracted_at"] = _parse_timestamps(df["extracted_at"], "extracted_at", assume_utc)

    for column in NUMERIC_COLUMNS:
        try:
            df[column] = pd.to_numeric(df[column], errors="raise")
        except (ValueError, TypeError) as exc:
            raise WeatherCsvValidationError(f"Column '{column}' must be numeric: {exc}") from exc

    if not (df["weather_code"] % 1 == 0).all():
        raise WeatherCsvValidationError("weather_code must contain whole numbers.")
    df["weather_code"] = df["weather_code"].astype("int64")

    for column, (low, high) in VALUE_RANGES.items():
        bad = df[(df[column] < low) | (df[column] > high)]
        if not bad.empty:
            raise WeatherCsvValidationError(
                f"{len(bad)} row(s) have {column} outside [{low}, {high}] "
                f"(first offending value: {bad[column].iloc[0]})."
            )

    duplicates = int(df.duplicated(subset=["city_key", "recorded_at"]).sum())
    if duplicates:
        raise WeatherCsvValidationError(
            f"Found {duplicates} duplicate city_key/recorded_at records."
        )

    unknown = sorted(set(df["city_key"]) - set(known_city_keys))
    if unknown:
        raise WeatherCsvValidationError(f"Unknown cities: {unknown}")

    return df


def _fetch_city_keys(connection: Optional[Connection] = None) -> Set[str]:
    with transaction(connection) as conn:
        return set(conn.execute(text("SELECT city_key FROM dbo.cities")).scalars().all())


def validate_weather_csv(
    csv_path,
    assume_utc: bool = False,
    connection: Optional[Connection] = None,
) -> pd.DataFrame:
    csv_path = Path(csv_path)
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)
    df = pd.read_csv(csv_path)
    return validate_weather_dataframe(df, _fetch_city_keys(connection), assume_utc=assume_utc)


def load_weather_csv(
    csv_path,
    replace_existing: bool = False,
    assume_utc: bool = False,
    connection: Optional[Connection] = None,
) -> int:
    """Validate ``csv_path`` and load it into ``dbo.staging_weather``.

    The emptiness check, optional delete, and insert run in one transaction
    under the pipeline lock, so a half-loaded staging table is impossible and
    two loaders cannot interleave. Returns the number of rows loaded.
    """
    df = validate_weather_csv(csv_path, assume_utc=assume_utc, connection=connection)

    with transaction(connection) as conn:
        acquire_pipeline_lock(conn)

        existing = conn.execute(text("SELECT COUNT(*) FROM dbo.staging_weather")).scalar_one()
        if existing and not replace_existing:
            raise RuntimeError(
                f"Staging table already contains {existing} rows; "
                "pass replace_existing=True to replace the snapshot."
            )
        if existing:
            conn.execute(text("DELETE FROM dbo.staging_weather"))

        df.to_sql(
            name="staging_weather",
            con=conn,
            schema="dbo",
            if_exists="append",
            index=False,
            chunksize=500,
            method=None,
        )

    logger.info("Loaded %d rows into dbo.staging_weather (replaced %d).", len(df), existing)
    return len(df)
