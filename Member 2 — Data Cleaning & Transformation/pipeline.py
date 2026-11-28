"""Member 2 orchestration: load -> dedup -> clean -> write outputs.

Usage (from the repo root):
    python "Member 2 — Data Cleaning & Transformation/pipeline.py"
Outputs go to Member 2's own output/ folder; raw_data is only ever read.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from cleaner import clean_weather
from dedup import deduplicate
from loader import HOURLY_VARIABLES, load_all

HERE = Path(__file__).resolve().parent
DEFAULT_RAW = HERE.parent / "Member 1 — Data Extraction" / "raw_data"
DEFAULT_OUT = HERE / "output"


def to_staging_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Map the cleaned frame to the contract's staging_raw_weather columns."""
    return pd.DataFrame({
        "city": df["city_name"],
        "city_key": df["city_key"],
        "recorded_at": df["time"],
        "temperature_celsius": df["temperature_2m"],
        "relative_humidity_pct": df["relative_humidity_2m"],
        "precipitation_mm": df["precipitation"],
        "wind_speed_kmh": df["wind_speed_10m"],
        "weather_code": df["weather_code"],
        "extracted_at": df["extracted_at_utc"],
    })


def run(raw_dir=DEFAULT_RAW, out_dir=DEFAULT_OUT, impute=True, max_gap_hours=3) -> dict:
    raw_dir, out_dir = Path(raw_dir), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    loaded, load_report = load_all(raw_dir)
    deduped, conflicts, dedup_summary = deduplicate(loaded)
    cleaned, clean_report = clean_weather(deduped, impute=impute, max_gap_hours=max_gap_hours)

    cleaned.to_csv(out_dir / "weather_clean.csv", index=False)
    to_staging_frame(cleaned).to_csv(out_dir / "weather_staging.csv", index=False)
    conflicts.to_csv(out_dir / "dedup_conflicts.csv", index=False)
    if not load_report.quarantined.empty:
        load_report.quarantined.to_csv(out_dir / "quarantined_rows.csv", index=False)

    report = {
        "raw_dir": str(raw_dir),
        "files": {
            "found": load_report.files_found,
            "loaded": load_report.files_loaded,
            "failed": load_report.failed_files,
        },
        "warnings": load_report.warnings,
        "non_numeric_coerced_to_null": load_report.non_numeric_coerced,
        "rows_quarantined_null_time": int(len(load_report.quarantined)),
        "dedup": dedup_summary,
        "cleaning": clean_report,
        "rows_per_city": cleaned.groupby("city_key").size().to_dict() if len(cleaned) else {},
    }
    (out_dir / "quality_report.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
    )
    return report


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw-dir", default=str(DEFAULT_RAW))
    ap.add_argument("--out-dir", default=str(DEFAULT_OUT))
    ap.add_argument("--no-impute", action="store_true", help="flag nulls only, never interpolate")
    ap.add_argument("--max-gap-hours", type=int, default=3)
    a = ap.parse_args(argv)
    rep = run(a.raw_dir, a.out_dir, impute=not a.no_impute, max_gap_hours=a.max_gap_hours)
    print(json.dumps({k: rep[k] for k in ("files", "dedup", "rows_per_city")}, indent=2, default=str))
    return 1 if rep["files"]["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
