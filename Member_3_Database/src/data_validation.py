"""Database quality checks, grouped by pipeline stage.

Scopes:  "staging" -> checked before the incremental load
         "clean"   -> checked after the incremental load
         "summary" -> checked after the daily summary

Severity: "error"   non-zero result fails the pipeline
          "warning" logged, does not fail
          "info"    counts only
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Connection

from src.database import transaction

logger = logging.getLogger(__name__)

ALL_SCOPES = ("staging", "clean", "summary")


class DataValidationError(ValueError):
    """One or more error-severity checks failed."""


@dataclass(frozen=True)
class Check:
    name: str
    scope: str
    severity: str
    sql: str


_RANGE_BAD = (
    "(relative_humidity_pct < 0 OR relative_humidity_pct > 100)"
)

CHECKS: List[Check] = [
    # ---- informational counts -------------------------------------------
    Check("staging_records", "staging", "info", "SELECT COUNT(*) FROM dbo.staging_weather"),
    Check("clean_records", "clean", "info", "SELECT COUNT(*) FROM dbo.weather_clean"),
    Check("daily_summary_records", "summary", "info", "SELECT COUNT(*) FROM dbo.daily_summary"),
    Check("cities_count", "staging", "info", "SELECT COUNT(*) FROM dbo.cities"),
    # ---- staging ---------------------------------------------------------
    Check(
        "staging_duplicate_keys", "staging", "error",
        """SELECT COUNT(*) FROM (SELECT city_key, recorded_at FROM dbo.staging_weather
           GROUP BY city_key, recorded_at HAVING COUNT(*) > 1) AS d""",
    ),
    Check(
        "staging_unknown_cities", "staging", "error",
        """SELECT COUNT(*) FROM dbo.staging_weather AS s
           LEFT JOIN dbo.cities AS c ON c.city_key = s.city_key WHERE c.city_id IS NULL""",
    ),
    Check(
        "staging_out_of_range", "staging", "error",
        f"""SELECT COUNT(*) FROM dbo.staging_weather
            WHERE {_RANGE_BAD} OR precipitation_mm < 0 OR wind_speed_kmh < 0
               OR weather_code < 0 OR weather_code > 99""",
    ),
    # ---- clean -----------------------------------------------------------
    Check(
        "duplicate_weather_records", "clean", "error",
        """SELECT COUNT(*) FROM (SELECT city_id, recorded_at FROM dbo.weather_clean
           GROUP BY city_id, recorded_at HAVING COUNT(*) > 1) AS d""",
    ),
    Check(
        "orphan_weather_records", "clean", "error",
        """SELECT COUNT(*) FROM dbo.weather_clean AS w
           LEFT JOIN dbo.cities AS c ON c.city_id = w.city_id WHERE c.city_id IS NULL""",
    ),
    Check(
        "null_weather_records", "clean", "error",
        "SELECT COUNT(*) FROM dbo.weather_clean WHERE city_id IS NULL OR recorded_at IS NULL",
    ),
    Check(
        "invalid_humidity", "clean", "error",
        f"SELECT COUNT(*) FROM dbo.weather_clean WHERE {_RANGE_BAD}",
    ),
    Check(
        "negative_precipitation", "clean", "error",
        "SELECT COUNT(*) FROM dbo.weather_clean WHERE precipitation_mm < 0",
    ),
    Check(
        "negative_wind_speed", "clean", "error",
        "SELECT COUNT(*) FROM dbo.weather_clean WHERE wind_speed_kmh < 0",
    ),
    Check(
        "invalid_weather_code", "clean", "error",
        "SELECT COUNT(*) FROM dbo.weather_clean WHERE weather_code < 0 OR weather_code > 99",
    ),
    Check(
        "staging_keys_missing_from_clean", "clean", "error",
        """SELECT COUNT(*) FROM dbo.staging_weather AS s
           INNER JOIN dbo.cities AS c ON c.city_key = s.city_key
           LEFT JOIN dbo.weather_clean AS w
                  ON w.city_id = c.city_id AND w.recorded_at = s.recorded_at
           WHERE w.weather_id IS NULL""",
    ),
    Check(
        "null_measurement_values", "clean", "warning",
        """SELECT COUNT(*) FROM dbo.weather_clean
           WHERE temperature_celsius IS NULL OR relative_humidity_pct IS NULL
              OR precipitation_mm IS NULL OR wind_speed_kmh IS NULL""",
    ),
    # ---- summary ---------------------------------------------------------
    Check(
        "duplicate_daily_summaries", "summary", "error",
        """SELECT COUNT(*) FROM (SELECT city_id, summary_date FROM dbo.daily_summary
           GROUP BY city_id, summary_date HAVING COUNT(*) > 1) AS d""",
    ),
    Check(
        "null_daily_summaries", "summary", "error",
        "SELECT COUNT(*) FROM dbo.daily_summary WHERE city_id IS NULL OR summary_date IS NULL",
    ),
    Check(
        "summary_min_avg_max_violations", "summary", "error",
        """SELECT COUNT(*) FROM dbo.daily_summary
           WHERE min_temperature > avg_temperature OR avg_temperature > max_temperature""",
    ),
    Check(
        # Recompute every day from weather_clean and compare with daily_summary:
        # counts missing days, extra days, and any differing value.
        "daily_summary_reconciliation_errors", "summary", "error",
        """
        WITH agg AS (
            SELECT city_id,
                   CONVERT(DATE, SWITCHOFFSET(recorded_at, '+00:00')) AS summary_date,
                   CAST(AVG(temperature_celsius) AS DECIMAL(5,2)) AS avg_temperature,
                   CAST(MIN(temperature_celsius) AS DECIMAL(5,2)) AS min_temperature,
                   CAST(MAX(temperature_celsius) AS DECIMAL(5,2)) AS max_temperature,
                   CAST(AVG(relative_humidity_pct) AS DECIMAL(5,2)) AS avg_humidity,
                   CAST(SUM(precipitation_mm) AS DECIMAL(8,2)) AS total_precipitation,
                   CAST(AVG(wind_speed_kmh) AS DECIMAL(6,2)) AS avg_wind_speed
            FROM dbo.weather_clean
            GROUP BY city_id, CONVERT(DATE, SWITCHOFFSET(recorded_at, '+00:00'))
        )
        SELECT COUNT(*)
        FROM agg
        FULL OUTER JOIN dbo.daily_summary AS d
               ON d.city_id = agg.city_id AND d.summary_date = agg.summary_date
        WHERE agg.city_id IS NULL OR d.city_id IS NULL
           OR EXISTS (
                SELECT agg.avg_temperature, agg.min_temperature, agg.max_temperature,
                       agg.avg_humidity, agg.total_precipitation, agg.avg_wind_speed
                EXCEPT
                SELECT d.avg_temperature, d.min_temperature, d.max_temperature,
                       d.avg_humidity, d.total_precipitation, d.avg_wind_speed)
        """,
    ),
    Check(
        "partial_days", "summary", "warning",
        """SELECT COUNT(*) FROM (
               SELECT city_id, CONVERT(DATE, SWITCHOFFSET(recorded_at, '+00:00')) AS d
               FROM dbo.weather_clean
               GROUP BY city_id, CONVERT(DATE, SWITCHOFFSET(recorded_at, '+00:00'))
               HAVING COUNT(*) <> 24) AS p""",
    ),
]

_REQUIRED_ROWS = {  # scope -> info check that must be > 0 when require_data=True
    "staging": "staging_records",
    "clean": "clean_records",
    "summary": "daily_summary_records",
}


def validate_database(
    scopes: Optional[Iterable[str]] = None,
    connection: Optional[Connection] = None,
) -> pd.DataFrame:
    """Run the checks for ``scopes`` (default: all) and return a report."""
    scopes = tuple(scopes) if scopes is not None else ALL_SCOPES
    unknown = set(scopes) - set(ALL_SCOPES)
    if unknown:
        raise ValueError(f"Unknown scope(s): {sorted(unknown)}")

    rows = []
    with transaction(connection) as conn:
        for check in CHECKS:
            if check.scope not in scopes:
                continue
            value = int(conn.execute(text(check.sql)).scalar_one())
            if check.severity == "info":
                status = "INFO"
            else:
                status = "PASS" if value == 0 else ("FAIL" if check.severity == "error" else "WARN")
            rows.append(
                {"Check": check.name, "Result": value, "Scope": check.scope,
                 "Severity": check.severity, "Status": status}
            )
    return pd.DataFrame(rows, columns=["Check", "Result", "Scope", "Severity", "Status"])


def assert_database_valid(
    scopes: Optional[Iterable[str]] = None,
    require_data: bool = True,
    expected_cities: Optional[int] = None,
    connection: Optional[Connection] = None,
) -> pd.DataFrame:
    """Raise :class:`DataValidationError` if any error-severity check fails."""
    scopes = tuple(scopes) if scopes is not None else ALL_SCOPES
    report = validate_database(scopes, connection)
    results: Dict[str, int] = dict(zip(report["Check"], report["Result"]))

    errors = [
        f"{r.Check}: {r.Result}" for r in report.itertuples() if r.Status == "FAIL"
    ]
    if require_data:
        for scope in scopes:
            name = _REQUIRED_ROWS[scope]
            if results.get(name, 0) == 0:
                errors.append(f"{name} is 0 (table is empty).")
    if expected_cities is not None and "cities_count" in results:
        if results["cities_count"] != expected_cities:
            errors.append(f"Expected {expected_cities} cities, found {results['cities_count']}.")

    for r in report.itertuples():
        if r.Status == "WARN":
            logger.warning("Validation warning %s = %s", r.Check, r.Result)

    if errors:
        raise DataValidationError("Database validation failed:\n" + "\n".join(errors))
    return report


def report_to_records(report: pd.DataFrame) -> List[dict]:
    """JSON-safe list of dicts (native Python types)."""
    return [
        {"check": str(r.Check), "result": int(r.Result), "scope": str(r.Scope),
         "severity": str(r.Severity), "status": str(r.Status)}
        for r in report.itertuples()
    ]
