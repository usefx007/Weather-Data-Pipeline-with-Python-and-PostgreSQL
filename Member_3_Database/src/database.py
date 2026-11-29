"""Database connection management (SQLAlchemy + pyodbc, SQL Server).

Configuration comes from environment variables (optionally loaded from a
``.env`` file in the project root). See ``.env.example``.

    DB_SERVER                    default: localhost  (may be host\\instance)
    DB_PORT                      default: 1433       (ignored for named instances)
    DB_NAME                      default: WeatherDataWarehouse
    DB_DRIVER                    default: ODBC Driver 18 for SQL Server
    DB_AUTH                      "windows" (default) or "sql"
    DB_USER / DB_PASSWORD        required when DB_AUTH=sql
    DB_ENCRYPT                   default: yes
    DB_TRUST_SERVER_CERTIFICATE  default: yes  (local dev; set "no" with a real certificate)
    PIPELINE_LOCK_TIMEOUT_MS     default: 30000

The engine is created lazily on first use, so importing this module never
touches the network and unit tests can run without a database.
"""
from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from typing import Iterator, Optional

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Connection, Engine

PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Real environment variables win over .env (load_dotenv does not override).
load_dotenv(PROJECT_ROOT / ".env")

logger = logging.getLogger(__name__)

# One application lock serialises every pipeline stage that writes data.
PIPELINE_LOCK_RESOURCE = "weather_pipeline"


class PipelineLockError(RuntimeError):
    """Raised when another pipeline run holds the application lock."""


def _env(name: str, default: Optional[str] = None) -> Optional[str]:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _yes_no(name: str, default: str) -> str:
    value = (_env(name, default) or default).lower()
    if value in ("1", "true", "yes", "y"):
        return "yes"
    if value in ("0", "false", "no", "n"):
        return "no"
    raise ValueError(f"{name} must be yes/no, got {value!r}")


def build_connection_url() -> URL:
    """Build the SQLAlchemy URL from the environment (no I/O)."""
    server = _env("DB_SERVER", "localhost")
    port = _env("DB_PORT", "1433")
    database = _env("DB_NAME", "WeatherDataWarehouse")
    driver = _env("DB_DRIVER", "ODBC Driver 18 for SQL Server")
    auth = (_env("DB_AUTH", "windows") or "windows").lower()

    query = {
        "driver": driver,
        "Encrypt": _yes_no("DB_ENCRYPT", "yes"),
        "TrustServerCertificate": _yes_no("DB_TRUST_SERVER_CERTIFICATE", "yes"),
    }

    username = password = None
    if auth == "windows":
        query["trusted_connection"] = "yes"
    elif auth == "sql":
        username = _env("DB_USER")
        password = os.getenv("DB_PASSWORD")
        if not username or not password:
            raise ValueError("DB_AUTH=sql requires DB_USER and DB_PASSWORD.")
    else:
        raise ValueError(f"DB_AUTH must be 'windows' or 'sql', got {auth!r}")

    # A named instance (host\INSTANCE) is resolved by SQL Browser; no port allowed.
    use_port = None if (not port or "\\" in server) else int(port)

    return URL.create(
        "mssql+pyodbc",
        username=username,
        password=password,
        host=server,
        port=use_port,
        database=database,
        query=query,
    )


def create_db_engine() -> Engine:
    """Create a new engine. Prefer :func:`get_engine`, which caches one."""
    return create_engine(
        build_connection_url(),
        pool_pre_ping=True,
        pool_recycle=1800,
        fast_executemany=False,  # keeps datetimeoffset/decimal binding predictable
    )


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    return create_db_engine()


def reset_engine() -> None:
    """Dispose the cached engine (e.g. after changing environment variables)."""
    if get_engine.cache_info().currsize:
        get_engine().dispose()
    get_engine.cache_clear()


def __getattr__(name: str):
    # Backwards compatibility: ``from src.database import engine`` still works,
    # but the engine is only created when it is first requested.
    if name == "engine":
        return get_engine()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


@contextmanager
def transaction(connection: Optional[Connection] = None) -> Iterator[Connection]:
    """Yield a connection inside a transaction.

    * No ``connection`` given: open one, commit on success, roll back on error.
    * ``connection`` given: the caller owns the transaction (used by tests to
      run against real tables and roll everything back).
    """
    if connection is not None:
        yield connection
        return
    with get_engine().begin() as conn:
        yield conn


def acquire_pipeline_lock(connection: Connection, timeout_ms: Optional[int] = None) -> None:
    """Take the transaction-scoped application lock or raise PipelineLockError.

    Must be called inside a transaction; SQL Server releases the lock on
    COMMIT/ROLLBACK, so a crashed run can never leave it behind.
    """
    if timeout_ms is None:
        timeout_ms = int(_env("PIPELINE_LOCK_TIMEOUT_MS", "30000"))
    result = connection.execute(
        text(
            "SET NOCOUNT ON; DECLARE @rc INT; "
            f"EXEC @rc = sys.sp_getapplock @Resource = N'{PIPELINE_LOCK_RESOURCE}', "
            "@LockMode = 'Exclusive', @LockOwner = 'Transaction', "
            f"@LockTimeout = {int(timeout_ms)}; SELECT @rc;"
        )
    ).scalar_one()
    if result < 0:
        raise PipelineLockError(
            f"Another pipeline run holds the '{PIPELINE_LOCK_RESOURCE}' lock "
            f"(sp_getapplock returned {result})."
        )


def test_connection() -> dict:
    """Return server/database/login names; raises if the database is unreachable."""
    with get_engine().connect() as connection:
        row = connection.execute(
            text(
                "SELECT @@SERVERNAME AS server_name, DB_NAME() AS database_name, "
                "SYSTEM_USER AS login_name"
            )
        ).mappings().one()
    return dict(row)


test_connection.__test__ = False  # not a pytest test
