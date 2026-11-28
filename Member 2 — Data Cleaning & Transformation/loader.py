"""Loading layer for Member 2.

Reads Member 1's raw JSON snapshots (strictly read-only) and turns each one
into a tidy DataFrame that carries its own lineage (source_file,
extracted_at_utc, row_in_file).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
]
LINEAGE_COLUMNS = ["city_name", "city_key", "extracted_at_utc", "source_file", "row_in_file"]


class SnapshotError(ValueError):
    """A raw file violates the data contract and cannot be used."""


@dataclass
class LoadReport:
    files_found: int = 0
    files_loaded: int = 0
    failed_files: list = field(default_factory=list)  # [{"file":..., "reason":...}]
    warnings: list = field(default_factory=list)
    non_numeric_coerced: dict = field(default_factory=dict)
    rows_loaded: int = 0
    quarantined: pd.DataFrame = field(default_factory=pd.DataFrame)


def discover_snapshot_files(raw_dir) -> list[Path]:
    """raw_data/*/*.json, ignoring Member 1's temporary '.tmp_*' files."""
    raw_dir = Path(raw_dir)
    return sorted(
        p for p in raw_dir.glob("*/*.json")
        if p.is_file() and not p.name.startswith(".tmp_")
    )


def load_snapshot(path, raw_dir):
    """Return (DataFrame, warnings, coerced_counts) for one raw file.

    The file is opened in read-only binary mode and never written to.
    """
    path, raw_dir = Path(path), Path(raw_dir)
    try:
        with open(path, "rb") as fh:
            data = json.load(fh)
    except (OSError, ValueError) as exc:
        raise SnapshotError(f"unreadable JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise SnapshotError("top-level JSON value is not an object")
    meta = data.get("metadata")
    api = data.get("original_api_response")
    if not isinstance(meta, dict) or not isinstance(api, dict):
        raise SnapshotError("missing 'metadata' or 'original_api_response'")
    for key in ("city", "city_key", "extracted_at_utc"):
        if not meta.get(key):
            raise SnapshotError(f"metadata.{key} is missing or empty")
    hourly = api.get("hourly")
    if not isinstance(hourly, dict):
        raise SnapshotError("original_api_response.hourly is missing")
    missing = [k for k in ["time", *HOURLY_VARIABLES] if k not in hourly]
    if missing:
        raise SnapshotError(f"hourly is missing arrays: {missing}")
    lengths = {k: len(hourly[k]) for k in ["time", *HOURLY_VARIABLES]}
    if len(set(lengths.values())) != 1:
        raise SnapshotError(f"hourly arrays are not parallel: {lengths}")

    extracted = pd.to_datetime(meta["extracted_at_utc"], utc=True, errors="coerce")
    if pd.isna(extracted):
        raise SnapshotError(f"invalid extracted_at_utc: {meta['extracted_at_utc']!r}")

    warnings = []
    if meta["city_key"] != path.parent.name:
        warnings.append(
            f"{path.name}: metadata.city_key={meta['city_key']!r} "
            f"differs from directory {path.parent.name!r} (metadata is trusted)"
        )

    df = pd.DataFrame({k: hourly[k] for k in ["time", *HOURLY_VARIABLES]})
    df["time"] = pd.to_datetime(df["time"], utc=True, errors="coerce")

    coerced = {}
    for col in HOURLY_VARIABLES:
        numeric = pd.to_numeric(df[col], errors="coerce")
        n_bad = int((df[col].notna() & numeric.isna()).sum())
        if n_bad:
            coerced[col] = n_bad
        df[col] = numeric.astype("float64")

    df.insert(0, "city_name", meta["city"])
    df.insert(1, "city_key", meta["city_key"])
    df.insert(2, "extracted_at_utc", extracted)
    df.insert(3, "source_file", path.relative_to(raw_dir).as_posix())
    df.insert(4, "row_in_file", range(len(df)))
    return df, warnings, coerced


def load_all(raw_dir):
    """Load every snapshot. A bad file is reported and skipped, never fatal."""
    raw_dir = Path(raw_dir)
    report = LoadReport()
    files = discover_snapshot_files(raw_dir)
    report.files_found = len(files)

    frames = []
    for path in files:
        try:
            df, warns, coerced = load_snapshot(path, raw_dir)
        except SnapshotError as exc:
            report.failed_files.append({"file": path.relative_to(raw_dir).as_posix(), "reason": str(exc)})
            continue
        frames.append(df)
        report.files_loaded += 1
        report.warnings.extend(warns)
        for col, n in coerced.items():
            report.non_numeric_coerced[col] = report.non_numeric_coerced.get(col, 0) + n

    if not frames:
        return pd.DataFrame(columns=[*LINEAGE_COLUMNS, "time", *HOURLY_VARIABLES]), report

    df = pd.concat(frames, ignore_index=True)
    # Contract: `time` is strictly non-null. Rows violating it can't be keyed,
    # so they are quarantined (kept in the report), not silently dropped.
    bad_time = df["time"].isna()
    report.quarantined = df[bad_time].copy()
    df = df[~bad_time].reset_index(drop=True)
    report.rows_loaded = len(df)
    return df, report
