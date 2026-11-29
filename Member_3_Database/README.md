# Automated Weather Data Pipeline - Member 3: Database Engineering

SQL Server schema + Python modules that take weather data from **`staging_weather` -> `weather_clean` -> `daily_summary`** with validation at every stage.

> Scope: database, staging, clean data, aggregation, validation, orchestration. Extraction and raw-data storage belong to other team members and are outside this package.

## Layout

```
sql/01_create_database.sql          database + schema (re-runnable, never drops/alters existing objects)
sql/02_seed_cities.sql              the five cities (idempotent)
sql/optional_03_staging_hardening.sql   OPTIONAL: unique key + CHECKs on staging (review first)
src/database.py                     lazy engine, env-based config, transactions, application lock
src/load_weather.py                 CSV validation + load into staging
src/incremental_load.py             staging -> weather_clean (insert / update / unchanged / stale / conflict)
src/daily_summary.py                weather_clean -> daily_summary (UTC days, writes only changes)
src/data_validation.py              quality checks by stage; fail-fast assertions
src/run_pipeline.py                 orchestration + CLI + Airflow task functions
tests/                              55 offline tests + 19 database integration tests
airflow/weather_pipeline_dag.py     EXAMPLE DAG for Member 5 (untested)
docs/                               ERD, testing, Airflow handoff, engineering audit
notebooks/database_integration.ipynb   thin driver notebook (logic lives in src/)
```

## Setup

1. **Database** (SSMS, or `sqlcmd -S localhost -E -C -i <file>`): run `sql/01_create_database.sql`, then `sql/02_seed_cities.sql`. Both are safe to re-run. The database is created with instance-default file locations (no machine-specific paths). Database options (`RECOVERY SIMPLE`, ...) are applied only when the script creates the database.
2. **Python 3.10+**: `python -m venv .venv`, activate it, `pip install -r requirements.txt`.
3. **ODBC Driver 18 for SQL Server** must be installed on the machine that runs Python.
4. **Config**: copy `.env.example` to `.env` and edit. `DB_AUTH=windows` (default) works for local Windows development; use `DB_AUTH=sql` with `DB_USER`/`DB_PASSWORD` for Docker/Linux/Airflow. `.env` is git-ignored - never commit it.

## Run

```bash
# 1. put the staging CSV into dbo.staging_weather (snapshot replace)
python -m src.run_pipeline --stage load-staging --csv path/to/weather_staging.csv

# 2. staging -> clean -> summary, with validation gates (all stages)
python -m src.run_pipeline
```

Individual stages: `--stage validate-staging | incremental-load | validate-clean | daily-summary | validate`. Each prints one JSON line on stdout (logs go to stderr). Exit codes: `0` ok, `1` unexpected error, `2` data/validation error, `3` another run holds the lock.

From Python: `from src.run_pipeline import run_pipeline; result = run_pipeline()` (returns a JSON-serialisable dict).

Expected staging CSV columns: `city, city_key, recorded_at, temperature_celsius, relative_humidity_pct, precipitation_mm, wind_speed_kmh, weather_code, extracted_at`. Timestamps must carry a UTC offset (`...+00:00` / `Z`); naive timestamps are rejected unless `--assume-utc` is given.

## How the load works (design decisions)

| Situation (same `city_id` + `recorded_at`) | Behaviour |
|---|---|
| No clean row | **insert** |
| All 5 measurements identical (NULL-safe) | **unchanged - not written**, even if `extracted_at` is newer |
| Values differ, staging `extracted_at` newer | **update** in place |
| Values differ, staging `extracted_at` older | **stale - rejected**, target kept |
| Values differ, same `extracted_at` | **conflict - target kept**, reported (`--conflict-policy error` aborts instead) |

* One transaction per stage; any error rolls the stage back.
* A transaction-scoped application lock (`sp_getapplock`) serialises stages that write data, and target rows are read with `UPDLOCK, HOLDLOCK`; `UQ_weather_city_time` / `UQ_daily_city_date` remain the last line of defence against duplicates.
* Daily summaries are whole **UTC** days. Values are computed into a temp table typed like the target columns (identical rounding), compared NULL-safely, and only new/changed days are written. A re-run with unchanged data writes nothing.
* Validation gates: staging is validated before loading, clean data before summarising, everything after. A failing gate stops dependent stages.

## Tests

```bash
pip install -r requirements-dev.txt
pytest                                   # offline tests (no database needed)
RUN_DB_TESTS=1 DB_NAME=WeatherDataWarehouse_Test pytest tests/test_sql_integration.py -v
```

See `docs/TESTING.md` for what has and has not been executed. Database tests run inside rolled-back transactions and refuse to run on a database whose name does not end in `_Test` unless `RUN_DB_TESTS_ON_PRIMARY=1`.

## Security notes

* No credentials in code; `.env` is git-ignored; `.env.example` has placeholders only.
* All SQL is static (the only interpolated values are module constants); file paths and data never become SQL text.
* `DB_TRUST_SERVER_CERTIFICATE` defaults to `yes` for local development - set it to `no` and install a trusted certificate for any shared/production server.
* Create a dedicated SQL login for the pipeline with only `SELECT/INSERT/UPDATE/DELETE` on the four tables (DELETE on staging is needed for snapshot replace).

## Handoff

* Member 5 (Airflow): `docs/AIRFLOW_HANDOFF.md`
* ERD: `docs/ERD.md` - Engineering audit and scores: `docs/AUDIT_REPORT.md`
