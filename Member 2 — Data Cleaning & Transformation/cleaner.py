"""Null / invalid-value handling. Runs AFTER deduplication.

Rules (see README):
  * Never drop a row because a sensor value is null.
  * Every originally-null cell is flagged in `is_missing_<col>`.
  * Values outside the contract's ranges become null and are flagged in
    `is_invalid_<col>` (they are not "fixed").
  * Only short gaps (<= max_gap_hours consecutive hours) of the continuous
    variables (temperature, humidity, wind speed) are linearly interpolated,
    per city, and flagged in `is_imputed_<col>`.
  * precipitation is never imputed (null != 0 mm) and weather_code is never
    imputed (categorical). Both stay null + flagged.
"""
from __future__ import annotations

import pandas as pd

from loader import HOURLY_VARIABLES

RANGES = {  # (min, max); None = unbounded. From data_contract.md section 4.3
    "temperature_2m": (-10.0, 60.0),
    "relative_humidity_2m": (0.0, 100.0),
    "precipitation": (0.0, None),
    "wind_speed_10m": (0.0, None),
    "weather_code": (0, 99),
}
IMPUTABLE = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"]


def _interpolate_short_gaps(series: pd.Series, max_gap: int) -> pd.Series:
    """Interpolate interior NaN runs of length <= max_gap on a full hourly grid.

    Hours with no row at all count as NaN on the grid, so we never bridge
    across absent timestamps with a "short" gap.
    """
    grid = pd.date_range(series.index.min(), series.index.max(), freq="h")
    g = series.reindex(grid)
    filled = g.interpolate(method="linear", limit_area="inside")
    is_na = g.isna()
    run_id = (is_na != is_na.shift()).cumsum()
    run_len = is_na.groupby(run_id).transform("sum")
    filled = filled.mask(is_na & (run_len > max_gap))
    # keep every original value untouched, take only filled values for null rows
    return series.where(series.notna(), filled.reindex(series.index)).round(2)


def clean_weather(df: pd.DataFrame, impute: bool = True, max_gap_hours: int = 3):
    """Return (cleaned_df, report_dict). Input must be deduplicated."""
    df = df.sort_values(["city_key", "time"]).reset_index(drop=True)
    if df.duplicated(["city_key", "time"]).any():
        raise ValueError("clean_weather expects a deduplicated frame")

    for col in HOURLY_VARIABLES:
        s = df[col].astype("float64")
        lo, hi = RANGES[col]
        bad = pd.Series(False, index=df.index)
        if lo is not None:
            bad |= s < lo
        if hi is not None:
            bad |= s > hi
        if col == "weather_code":
            bad |= s.notna() & ((s % 1) != 0)
        df[f"is_missing_{col}"] = s.isna()
        df[f"is_invalid_{col}"] = bad
        df[col] = s.mask(bad)

    for col in IMPUTABLE:
        df[f"is_imputed_{col}"] = False
    if impute:
        for _, idx in df.groupby("city_key").groups.items():
            for col in IMPUTABLE:
                sub = df.loc[idx].set_index("time")[col]
                new = _interpolate_short_gaps(sub, max_gap_hours)
                df.loc[idx, f"is_imputed_{col}"] = (sub.isna() & new.notna()).to_numpy()
                df.loc[idx, col] = new.to_numpy()

    df["weather_code"] = df["weather_code"].round().astype("Int64")

    report = {
        "max_gap_hours": max_gap_hours if impute else None,
        "per_column": {
            col: {
                "missing_original": int(df[f"is_missing_{col}"].sum()),
                "invalid_set_to_null": int(df[f"is_invalid_{col}"].sum()),
                "imputed": int(df[f"is_imputed_{col}"].sum()) if col in IMPUTABLE else 0,
                "still_null": int(df[col].isna().sum()),
            }
            for col in HOURLY_VARIABLES
        },
    }
    return df, report
