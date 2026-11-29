"""Connection configuration (no database needed)."""
import pytest

from src import database


def test_default_is_windows_auth_with_driver_18(monkeypatch):
    url = database.build_connection_url()
    assert url.query["driver"] == "ODBC Driver 18 for SQL Server"
    assert url.query["trusted_connection"] == "yes"
    assert url.database == "WeatherDataWarehouse"
    assert url.port == 1433 and url.username is None


def test_sql_auth_requires_credentials(monkeypatch):
    monkeypatch.setenv("DB_AUTH", "sql")
    with pytest.raises(ValueError, match="DB_USER and DB_PASSWORD"):
        database.build_connection_url()


def test_sql_auth_builds_url_and_hides_password(monkeypatch):
    monkeypatch.setenv("DB_AUTH", "sql")
    monkeypatch.setenv("DB_USER", "weather_etl")
    monkeypatch.setenv("DB_PASSWORD", "p@ss/w:rd")
    url = database.build_connection_url()
    assert "trusted_connection" not in url.query
    assert url.username == "weather_etl" and url.password == "p@ss/w:rd"
    assert "p@ss" not in url.render_as_string(hide_password=True)
    assert "p@ss" not in repr(url)


def test_invalid_auth_mode_rejected(monkeypatch):
    monkeypatch.setenv("DB_AUTH", "kerberos")
    with pytest.raises(ValueError, match="DB_AUTH"):
        database.build_connection_url()


def test_named_instance_omits_port(monkeypatch):
    monkeypatch.setenv("DB_SERVER", r"localhost\SQLEXPRESS")
    assert database.build_connection_url().port is None


def test_blank_values_fall_back_to_defaults(monkeypatch):
    monkeypatch.setenv("DB_NAME", "   ")
    assert database.build_connection_url().database == "WeatherDataWarehouse"


def test_encrypt_flags_validated(monkeypatch):
    monkeypatch.setenv("DB_TRUST_SERVER_CERTIFICATE", "no")
    assert database.build_connection_url().query["TrustServerCertificate"] == "no"
    monkeypatch.setenv("DB_ENCRYPT", "maybe")
    with pytest.raises(ValueError):
        database.build_connection_url()


def test_importing_module_does_not_create_engine():
    database.reset_engine()
    assert database.get_engine.cache_info().currsize == 0
