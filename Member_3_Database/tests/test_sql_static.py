"""Static checks of SQL text and setup scripts (no database needed)."""
import re
from pathlib import Path

import pytest

from src import daily_summary, incremental_load

ROOT = Path(__file__).resolve().parents[1]


def _script(name):
    return (ROOT / "sql" / name).read_text(encoding="utf-8-sig")


def test_incremental_update_only_touches_rows_classified_update():
    assert "WHERE s.action = 'update'" in incremental_load.UPDATE_SQL
    assert "WHERE action = 'insert'" in incremental_load.INSERT_SQL


def test_incremental_classification_is_null_safe_and_ordered_by_extracted_at():
    sql = incremental_load.CLASSIFY_SQL
    assert "EXCEPT" in sql                       # NULL-safe value comparison
    assert "s.extracted_at > t.extracted_at" in sql
    assert "s.extracted_at < t.extracted_at" in sql
    assert "UPDLOCK, HOLDLOCK" in sql            # key-range lock: no phantom duplicate inserts
    for column in incremental_load.VALUE_COLUMNS:
        assert f"s.{column}" in sql and f"t.{column}" in sql


def test_daily_summary_classification_and_update_filter():
    assert "EXCEPT" in daily_summary.CLASSIFY_SQL
    assert "UPDLOCK, HOLDLOCK" in daily_summary.CLASSIFY_SQL
    assert "WHERE a.action = 'update'" in daily_summary.UPDATE_SQL
    assert "SWITCHOFFSET(recorded_at, '+00:00')" in daily_summary.FILL_AGG_SQL  # UTC day


def test_no_merge_statement_remains():
    for sql in (incremental_load.CLASSIFY_SQL, incremental_load.UPDATE_SQL, incremental_load.INSERT_SQL):
        assert "MERGE" not in sql.upper()


@pytest.mark.parametrize("name", ["01_create_database.sql", "02_seed_cities.sql"])
def test_setup_scripts_are_non_destructive_and_portable(name):
    sql = _script(name)
    code = re.sub(r"/\*.*?\*/", "", sql, flags=re.S)           # strip block comments
    code = re.sub(r"--[^\n]*", "", code)                        # strip line comments
    assert not re.search(r"\b(DROP|TRUNCATE)\b", code, re.I)
    assert not re.search(r"\bDELETE\b", code, re.I)
    assert not re.search(r"[A-Za-z]:\\", code)                  # no hardcoded drive paths
    assert "FILENAME" not in code.upper()


def test_schema_script_guards_every_create():
    sql = _script("01_create_database.sql")
    tables = re.findall(r"CREATE TABLE dbo\.(\w+)", sql)
    assert set(tables) == {"cities", "staging_weather", "weather_clean", "daily_summary", "raw_weather"}
    for table in tables:
        assert f"OBJECT_ID(N'dbo.{table}', N'U') IS NULL" in sql
    for index in re.findall(r"CREATE (?:UNIQUE )?NONCLUSTERED INDEX (\w+)", sql):
        assert f"name = N'{index}'" in sql


def test_alter_database_only_runs_inside_create_branch():
    sql = _script("01_create_database.sql")
    first_alter = sql.index("ALTER DATABASE")
    assert sql.rfind("IF DB_ID(N'WeatherDataWarehouse') IS NULL", 0, first_alter) != -1
    assert sql.index("ELSE", first_alter) > first_alter  # the else-branch only PRINTs


def test_required_constraints_present_in_schema_script():
    sql = _script("01_create_database.sql")
    for name in ("UQ_weather_city_time", "UQ_daily_city_date", "FK_weather_clean_cities",
                 "FK_daily_summary_cities", "CK_weather_humidity", "CK_weather_precipitation",
                 "CK_weather_wind", "CK_weather_code", "UQ_cities_city_key"):
        assert name in sql


def test_seed_script_inserts_the_five_cities_idempotently():
    sql = _script("02_seed_cities.sql")
    for key in ("cairo", "alexandria", "mansoura", "aswan", "port_said"):
        assert f"'{key}'" in sql
    assert "WHERE NOT EXISTS" in sql
