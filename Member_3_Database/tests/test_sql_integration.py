"""Database integration tests - require a live SQL Server. NOT run by default.

Enable with:   RUN_DB_TESTS=1 pytest tests/test_sql_integration.py -v

Safety
  * Every test runs inside a transaction that is ROLLED BACK; nothing persists.
  * The tests DELETE from staging/clean/summary *inside that transaction* so
    they start from a known state - that is invisible after rollback but takes
    table locks, so by default they refuse to run unless DB_NAME ends with
    "_Test". Create a scratch copy with sql/01 + sql/02 (edit the database name),
    or set RUN_DB_TESTS_ON_PRIMARY=1 to accept the brief locking on the real DB.
  * Pipeline-level tests that COMMIT (marked `commits`) only run on a *_Test DB.
"""
import json
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_DB_TESTS") != "1", reason="set RUN_DB_TESTS=1 to run database integration tests"
)

ROOT = Path(__file__).resolve().parents[1]


def _is_test_db() -> bool:
    return (os.getenv("DB_NAME") or "").lower().endswith("_test")


@pytest.fixture(scope="module")
def engine():
    from src.database import get_engine
    if not _is_test_db() and os.getenv("RUN_DB_TESTS_ON_PRIMARY") != "1":
        pytest.skip("DB_NAME must end with _Test (or set RUN_DB_TESTS_ON_PRIMARY=1)")
    return get_engine()


@pytest.fixture
def conn(engine):
    """Connection inside a transaction that is always rolled back; tables emptied inside it."""
    connection = engine.connect()
    transaction = connection.begin()
    for table in ("daily_summary", "weather_clean", "staging_weather"):
        connection.execute(text(f"DELETE FROM dbo.{table}"))
    try:
        yield connection
    finally:
        transaction.rollback()
        connection.close()


@pytest.fixture
def cities(conn):
    rows = conn.execute(text("SELECT city_id, city_key, city_name FROM dbo.cities ORDER BY city_id")).all()
    if len(rows) < 2:
        pytest.skip("dbo.cities is not seeded (run sql/02_seed_cities.sql)")
    return rows


T0 = "2026-10-21T00:00:00+00:00"
OLD, MID, NEW = "2026-11-01T00:00:00+00:00", "2026-11-02T00:00:00+00:00", "2026-11-03T00:00:00+00:00"


def stage(conn, city, hour=0, temp=20.0, hum=50.0, prec=0.0, wind=10.0, code=1, extracted=MID, day="2026-10-21"):
    conn.execute(
        text(
            """INSERT INTO dbo.staging_weather (city, city_key, recorded_at, temperature_celsius,
                   relative_humidity_pct, precipitation_mm, wind_speed_kmh, weather_code, extracted_at)
               VALUES (:city, :key, CAST(:rec AS DATETIMEOFFSET(0)), :t, :h, :p, :w, :c,
                       CAST(:ext AS DATETIMEOFFSET(0)))"""
        ),
        {"city": city.city_name, "key": city.city_key, "rec": f"{day}T{hour:02d}:00:00+00:00",
         "t": temp, "h": hum, "p": prec, "w": wind, "c": code, "ext": extracted},
    )


def clean_row(conn, city, hour=0, day="2026-10-21"):
    return conn.execute(
        text(
            """SELECT weather_id, temperature_celsius, extracted_at FROM dbo.weather_clean
               WHERE city_id = :cid AND recorded_at = CAST(:rec AS DATETIMEOFFSET(0))"""
        ),
        {"cid": city.city_id, "rec": f"{day}T{hour:02d}:00:00+00:00"},
    ).one_or_none()


# ---- 1-3 connection / schema ---------------------------------------------
def test_01_database_connection(engine):
    from src.database import test_connection
    assert test_connection()["database_name"]


def test_02_tables_exist(conn):
    found = {r[0] for r in conn.execute(text("SELECT name FROM sys.tables")).all()}
    assert {"cities", "staging_weather", "weather_clean", "daily_summary"} <= found


def test_03_keys_and_constraints(conn):
    names = {r[0] for r in conn.execute(text(
        "SELECT name FROM sys.objects WHERE type IN ('PK','UQ','F','C')")).all()}
    for must in ("FK_weather_clean_cities", "FK_daily_summary_cities"):
        assert must in names
    unique = {r[0] for r in conn.execute(text(
        "SELECT name FROM sys.key_constraints WHERE type = 'UQ'")).all()}
    assert {"UQ_weather_city_time", "UQ_daily_city_date"} <= unique


# ---- 8 staging insertion via the real loader ----------------------------
def test_08_staging_insertion_from_csv(conn, cities, tmp_path):
    from src.load_weather import load_weather_csv
    rows = [{"city": c.city_name, "city_key": c.city_key,
             "recorded_at": f"2026-10-21T{h:02d}:00:00+00:00", "temperature_celsius": 20 + h,
             "relative_humidity_pct": 40, "precipitation_mm": 0.5, "wind_speed_kmh": 9,
             "weather_code": 2, "extracted_at": MID} for c in cities[:2] for h in range(3)]
    csv = tmp_path / "w.csv"
    pd.DataFrame(rows).to_csv(csv, index=False)
    assert load_weather_csv(csv, connection=conn) == 6
    assert conn.execute(text("SELECT COUNT(*) FROM dbo.staging_weather")).scalar_one() == 6
    with pytest.raises(RuntimeError, match="already contains"):          # repeated load refused
        load_weather_csv(csv, connection=conn)
    assert load_weather_csv(csv, replace_existing=True, connection=conn) == 6   # snapshot replace
    assert conn.execute(text("SELECT COUNT(*) FROM dbo.staging_weather")).scalar_one() == 6


# ---- 9-14 incremental load ------------------------------------------------
def test_09_10_new_records_inserted_exactly_once(conn, cities):
    from src.incremental_load import run_incremental_load
    for h in range(3):
        stage(conn, cities[0], h)
    first = run_incremental_load(connection=conn)
    assert (first["inserted"], first["updated"], first["unchanged"]) == (3, 0, 0)
    second = run_incremental_load(connection=conn)
    assert (second["inserted"], second["updated"], second["unchanged"]) == (0, 0, 3)
    assert conn.execute(text("SELECT COUNT(*) FROM dbo.weather_clean")).scalar_one() == 3


def test_11_existing_record_updated_when_source_is_newer(conn, cities):
    from src.incremental_load import run_incremental_load
    stage(conn, cities[0], temp=20.0, extracted=MID)
    run_incremental_load(connection=conn)
    before = clean_row(conn, cities[0])
    conn.execute(text("DELETE FROM dbo.staging_weather"))
    stage(conn, cities[0], temp=25.0, extracted=NEW)
    result = run_incremental_load(connection=conn)
    after = clean_row(conn, cities[0])
    assert result["updated"] == 1 and float(after.temperature_celsius) == 25.0
    assert after.weather_id == before.weather_id          # updated in place, not re-inserted


def test_12_older_source_cannot_overwrite_newer_target(conn, cities):
    from src.incremental_load import run_incremental_load
    stage(conn, cities[0], temp=25.0, extracted=NEW)
    run_incremental_load(connection=conn)
    conn.execute(text("DELETE FROM dbo.staging_weather"))
    stage(conn, cities[0], temp=10.0, extracted=OLD)
    result = run_incremental_load(connection=conn)
    assert result["stale_skipped"] == 1 and result["updated"] == 0
    assert float(clean_row(conn, cities[0]).temperature_celsius) == 25.0


def test_13_unchanged_records_are_not_written(conn, cities):
    from src.incremental_load import run_incremental_load
    for h in range(5):
        stage(conn, cities[0], h)
    run_incremental_load(connection=conn)
    again = run_incremental_load(connection=conn)
    assert again["unchanged"] == 5 and again["updated"] == 0 and again["inserted"] == 0


def test_13b_newer_extracted_at_but_identical_values_is_not_rewritten(conn, cities):
    from src.incremental_load import run_incremental_load
    stage(conn, cities[0], extracted=MID)
    run_incremental_load(connection=conn)
    conn.execute(text("DELETE FROM dbo.staging_weather"))
    stage(conn, cities[0], extracted=NEW)            # same values, newer extraction
    result = run_incremental_load(connection=conn)
    assert result["unchanged"] == 1 and result["updated"] == 0


def test_13c_null_values_compare_as_equal(conn, cities):
    from src.incremental_load import run_incremental_load
    conn.execute(text(
        """INSERT INTO dbo.staging_weather (city, city_key, recorded_at, extracted_at)
           VALUES (:c, :k, CAST(:r AS DATETIMEOFFSET(0)), CAST(:e AS DATETIMEOFFSET(0)))"""),
        {"c": cities[0].city_name, "k": cities[0].city_key, "r": T0, "e": MID})
    run_incremental_load(connection=conn)
    assert run_incremental_load(connection=conn)["unchanged"] == 1


def test_14_same_timestamp_conflict_policies(conn, cities):
    from src.incremental_load import IncrementalLoadError, run_incremental_load
    stage(conn, cities[0], temp=20.0, extracted=MID)
    run_incremental_load(connection=conn)
    conn.execute(text("DELETE FROM dbo.staging_weather"))
    stage(conn, cities[0], temp=49.0, extracted=MID)            # differs, same extracted_at
    skipped = run_incremental_load(connection=conn, conflict_policy="skip")
    assert skipped["conflicts"] == 1 and float(clean_row(conn, cities[0]).temperature_celsius) == 20.0
    with pytest.raises(IncrementalLoadError, match="same extracted_at"):
        run_incremental_load(connection=conn, conflict_policy="error")


def test_18_failure_handling_duplicate_staging_keys(conn, cities):
    from src.incremental_load import IncrementalLoadError, run_incremental_load
    stage(conn, cities[0])
    stage(conn, cities[0])                                   # duplicate (city_key, recorded_at)
    with pytest.raises(IncrementalLoadError, match="duplicate"):
        run_incremental_load(connection=conn)
    assert conn.execute(text("SELECT COUNT(*) FROM dbo.weather_clean")).scalar_one() == 0


def test_18b_empty_staging_is_an_error(conn):
    from src.incremental_load import IncrementalLoadError, run_incremental_load
    with pytest.raises(IncrementalLoadError, match="empty"):
        run_incremental_load(connection=conn)


# ---- 15-16 daily summary -------------------------------------------------
def test_15_daily_summary_calculation(conn, cities):
    from src.daily_summary import refresh_daily_summary
    from src.incremental_load import run_incremental_load
    temps, hums, precs, winds = [10.0, 20.0, 30.0], [30.0, 40.0, 50.0], [0.0, 1.5, 2.5], [5.0, 10.0, 15.0]
    for h in range(3):
        stage(conn, cities[0], h, temp=temps[h], hum=hums[h], prec=precs[h], wind=winds[h])
    run_incremental_load(connection=conn)
    result = refresh_daily_summary(connection=conn)
    assert result["inserted"] == 1
    row = conn.execute(text("SELECT * FROM dbo.daily_summary")).mappings().one()
    assert float(row["avg_temperature"]) == 20.0 and float(row["min_temperature"]) == 10.0
    assert float(row["max_temperature"]) == 30.0 and float(row["avg_humidity"]) == 40.0
    assert float(row["total_precipitation"]) == 4.0 and float(row["avg_wind_speed"]) == 10.0
    assert row["summary_date"] == date(2026, 10, 21)


def test_15b_utc_day_boundaries(conn, cities):
    from src.daily_summary import refresh_daily_summary
    from src.incremental_load import run_incremental_load
    stage(conn, cities[0], 23, day="2026-10-21")
    stage(conn, cities[0], 0, day="2026-10-22")
    run_incremental_load(connection=conn)
    refresh_daily_summary(connection=conn)
    dates = [r[0] for r in conn.execute(text("SELECT summary_date FROM dbo.daily_summary ORDER BY 1")).all()]
    assert dates == [date(2026, 10, 21), date(2026, 10, 22)]


def test_16_daily_summary_idempotent_and_updates_changed_days(conn, cities):
    from src.daily_summary import refresh_daily_summary
    from src.incremental_load import run_incremental_load
    stage(conn, cities[0], temp=20.0)
    run_incremental_load(connection=conn)
    assert refresh_daily_summary(connection=conn)["inserted"] == 1
    again = refresh_daily_summary(connection=conn)
    assert (again["inserted"], again["updated"], again["unchanged"]) == (0, 0, 1)
    conn.execute(text("DELETE FROM dbo.staging_weather"))
    stage(conn, cities[0], temp=30.0, extracted=NEW)
    run_incremental_load(connection=conn)
    changed = refresh_daily_summary(connection=conn)
    assert (changed["inserted"], changed["updated"]) == (0, 1)
    assert refresh_daily_summary(connection=conn, since_date=date(2026, 10, 21))["unchanged"] == 1


def test_16b_validation_reconciles_after_summary(conn, cities):
    from src.daily_summary import refresh_daily_summary
    from src.data_validation import assert_database_valid
    from src.incremental_load import run_incremental_load
    for h in range(24):
        stage(conn, cities[0], h, temp=10 + h * 0.5)
    run_incremental_load(connection=conn)
    refresh_daily_summary(connection=conn)
    report = assert_database_valid(connection=conn)
    assert dict(zip(report.Check, report.Result))["daily_summary_reconciliation_errors"] == 0
    conn.execute(text("UPDATE dbo.daily_summary SET avg_temperature = avg_temperature + 1"))
    from src.data_validation import DataValidationError
    with pytest.raises(DataValidationError, match="reconciliation"):
        assert_database_valid(connection=conn)


# ---- 17,19 pipeline (commits -> only on a *_Test database) ----------------
@pytest.mark.skipif(not _is_test_db(), reason="commits data; requires DB_NAME ending in _Test")
def test_17_19_pipeline_execution_and_repeat(engine, cities_committed):
    from src.run_pipeline import run_pipeline
    first = run_pipeline()
    second = run_pipeline()
    assert first["status"] == second["status"] == "success"
    assert second["incremental_load"]["inserted"] == 0 and second["incremental_load"]["updated"] == 0
    assert second["daily_summary"]["inserted"] == 0 and second["daily_summary"]["updated"] == 0


@pytest.fixture
def cities_committed(engine):
    with engine.begin() as c:
        rows = c.execute(text("SELECT city_id, city_key, city_name FROM dbo.cities ORDER BY city_id")).all()
        if not rows:
            pytest.skip("dbo.cities is not seeded")
        for table in ("daily_summary", "weather_clean", "staging_weather"):
            c.execute(text(f"DELETE FROM dbo.{table}"))
        for h in range(24):
            stage(c, rows[0], h, temp=15 + h * 0.25)
    yield rows
    with engine.begin() as c:
        for table in ("daily_summary", "weather_clean", "staging_weather"):
            c.execute(text(f"DELETE FROM dbo.{table}"))


# ---- 20 Airflow-facing interface ------------------------------------------
def test_20_cli_help_and_exit_codes():
    out = subprocess.run([sys.executable, "-m", "src.run_pipeline", "--help"], cwd=ROOT,
                         capture_output=True, text=True)
    assert out.returncode == 0 and "--stage" in out.stdout
    bad = subprocess.run([sys.executable, "-m", "src.run_pipeline", "--stage", "load-staging",
                          "--csv", "/nonexistent.csv"], cwd=ROOT, capture_output=True, text=True)
    assert bad.returncode in (1, 2)
    assert json.loads(bad.stdout.strip().splitlines()[-1])["status"] == "failed"
