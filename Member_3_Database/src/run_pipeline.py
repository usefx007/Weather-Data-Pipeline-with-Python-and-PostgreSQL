"""Pipeline orchestration and Airflow-facing interface.

Stages (each is idempotent and commits/rolls back as a unit):

    validate-staging  ->  incremental-load  ->  validate-clean  ->  daily-summary  ->  validate

A failed stage raises, so dependent stages never run. Raw-data extraction and
the CSV->staging load (``load-staging``) happen BEFORE this pipeline.

Python API (all return JSON-serialisable dicts and raise on failure):
    task_load_staging(csv_path, replace_existing=True, assume_utc=False)
    task_validate_staging()
    task_incremental_load(conflict_policy="skip")
    task_validate_clean()
    task_daily_summary(since_date=None)
    task_validate()
    run_pipeline()                      # all stages above, in order

CLI (recommended for Airflow BashOperator; last stdout line is a JSON result):
    python -m src.run_pipeline --stage {load-staging,validate-staging,incremental-load,
                                        validate-clean,daily-summary,validate,all}
Exit codes: 0 ok | 1 unexpected error | 2 validation/data error | 3 pipeline lock busy
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import date
from typing import Optional

from src import daily_summary, data_validation, incremental_load, load_weather
from src.database import PipelineLockError

logger = logging.getLogger("weather_pipeline")

EXIT_OK, EXIT_ERROR, EXIT_DATA, EXIT_LOCK = 0, 1, 2, 3


def _validation_result(report) -> dict:
    records = data_validation.report_to_records(report)
    return {
        "checks": records,
        "failed": [r["check"] for r in records if r["status"] == "FAIL"],
        "warnings": [r["check"] for r in records if r["status"] == "WARN"],
    }


# ---------------------------------------------------------------- tasks
def task_load_staging(csv_path: str, replace_existing: bool = True, assume_utc: bool = False) -> dict:
    rows = load_weather.load_weather_csv(csv_path, replace_existing=replace_existing, assume_utc=assume_utc)
    return {"stage": "load-staging", "rows_loaded": int(rows)}


def task_validate_staging() -> dict:
    report = data_validation.assert_database_valid(scopes=["staging"])
    return {"stage": "validate-staging", **_validation_result(report)}


def task_incremental_load(conflict_policy: str = "skip") -> dict:
    return {"stage": "incremental-load", **incremental_load.run_incremental_load(conflict_policy=conflict_policy)}


def task_validate_clean() -> dict:
    report = data_validation.assert_database_valid(scopes=["clean"])
    return {"stage": "validate-clean", **_validation_result(report)}


def task_daily_summary(since_date: Optional[date] = None) -> dict:
    return {"stage": "daily-summary", **daily_summary.refresh_daily_summary(since_date=since_date)}


def task_validate() -> dict:
    report = data_validation.assert_database_valid()
    return {"stage": "validate", **_validation_result(report)}


def run_pipeline(conflict_policy: str = "skip", since_date: Optional[date] = None) -> dict:
    """Run every stage in order; any failure stops the run and propagates."""
    started = time.monotonic()
    logger.info("Starting weather pipeline")
    results = {}

    results["validate_staging"] = task_validate_staging()
    results["incremental_load"] = task_incremental_load(conflict_policy)
    results["validate_clean"] = task_validate_clean()
    results["daily_summary"] = task_daily_summary(since_date)
    results["validation"] = task_validate()

    results["status"] = "success"
    results["duration_seconds"] = round(time.monotonic() - started, 3)
    logger.info("Pipeline completed in %.2fs", results["duration_seconds"])
    return results


# ------------------------------------------------------------------ CLI
def _configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.run_pipeline")
    parser.add_argument(
        "--stage",
        default="all",
        choices=["load-staging", "validate-staging", "incremental-load",
                 "validate-clean", "daily-summary", "validate", "all"],
    )
    parser.add_argument("--csv", help="CSV path (load-staging only)")
    parser.add_argument("--keep-staging", action="store_true",
                        help="load-staging: fail instead of replacing a non-empty staging table")
    parser.add_argument("--assume-utc", action="store_true",
                        help="load-staging: treat timezone-naive timestamps as UTC")
    parser.add_argument("--conflict-policy", default="skip", choices=list(incremental_load.CONFLICT_POLICIES))
    parser.add_argument("--since-date", type=date.fromisoformat,
                        help="daily-summary/all: only recompute UTC days from this date (YYYY-MM-DD)")
    args = parser.parse_args(argv)

    _configure_logging()
    try:
        if args.stage == "load-staging":
            if not args.csv:
                parser.error("--csv is required for --stage load-staging")
            result = task_load_staging(args.csv, replace_existing=not args.keep_staging, assume_utc=args.assume_utc)
        elif args.stage == "validate-staging":
            result = task_validate_staging()
        elif args.stage == "incremental-load":
            result = task_incremental_load(args.conflict_policy)
        elif args.stage == "validate-clean":
            result = task_validate_clean()
        elif args.stage == "daily-summary":
            result = task_daily_summary(args.since_date)
        elif args.stage == "validate":
            result = task_validate()
        else:
            result = run_pipeline(args.conflict_policy, args.since_date)
        result.setdefault("status", "success")
        print(json.dumps(result, default=str))
        return EXIT_OK
    except PipelineLockError as exc:
        logger.error("Pipeline lock busy: %s", exc)
        print(json.dumps({"status": "failed", "error_type": "PipelineLockError", "error": str(exc)}))
        return EXIT_LOCK
    except (ValueError, FileNotFoundError, RuntimeError) as exc:
        # ValueError covers WeatherCsvValidationError, IncrementalLoadError, DataValidationError.
        logger.error("%s: %s", type(exc).__name__, exc)
        print(json.dumps({"status": "failed", "error_type": type(exc).__name__, "error": str(exc)}))
        return EXIT_DATA
    except Exception as exc:  # noqa: BLE001 - last-resort handler for the CLI
        logger.exception("Unexpected pipeline failure")
        print(json.dumps({"status": "failed", "error_type": type(exc).__name__, "error": str(exc)}))
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
