"""Incremental load: dbo.staging_weather -> dbo.weather_clean.

Row classification (staging row vs. existing clean row with the same
city_id + recorded_at):

    insert     no clean row exists
    unchanged  all five measurement values are identical (NULL-safe) -> NOT written
    update     values differ AND staging.extracted_at >  clean.extracted_at
    stale      values differ AND staging.extracted_at <  clean.extracted_at -> rejected
    conflict   values differ AND staging.extracted_at == clean.extracted_at -> see policy

The whole load runs in ONE transaction under an application lock, and the
target rows are read with UPDLOCK/HOLDLOCK, so concurrent runs cannot insert
the same key twice and a failure rolls everything back.
"""
from __future__ import annotations

import logging
from typing import Dict, Optional

from sqlalchemy import text
from sqlalchemy.engine import Connection

from src.database import acquire_pipeline_lock, transaction

logger = logging.getLogger(__name__)

VALUE_COLUMNS = (
    "temperature_celsius",
    "relative_humidity_pct",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
)
CONFLICT_POLICIES = ("skip", "error")


class IncrementalLoadError(ValueError):
    """The staging data cannot be loaded safely."""


def _cols(prefix: str) -> str:
    return ", ".join(f"{prefix}.{c}" for c in VALUE_COLUMNS)


DROP_SRC_SQL = "IF OBJECT_ID('tempdb..#src') IS NOT NULL DROP TABLE #src;"

CREATE_SRC_SQL = """
CREATE TABLE #src (
    city_id               INT              NOT NULL,
    recorded_at           DATETIMEOFFSET(0) NOT NULL,
    temperature_celsius   DECIMAL(5,2)     NULL,
    relative_humidity_pct DECIMAL(5,2)     NULL,
    precipitation_mm      DECIMAL(6,2)     NULL,
    wind_speed_kmh        DECIMAL(6,2)     NULL,
    weather_code          INT              NULL,
    extracted_at          DATETIMEOFFSET(0) NOT NULL,
    action                VARCHAR(10)      NULL,
    PRIMARY KEY (city_id, recorded_at)
);
"""

FILL_SRC_SQL = """
INSERT INTO #src (city_id, recorded_at, temperature_celsius, relative_humidity_pct,
                  precipitation_mm, wind_speed_kmh, weather_code, extracted_at)
SELECT c.city_id, s.recorded_at, s.temperature_celsius, s.relative_humidity_pct,
       s.precipitation_mm, s.wind_speed_kmh, s.weather_code, s.extracted_at
FROM dbo.staging_weather AS s
INNER JOIN dbo.cities AS c ON c.city_key = s.city_key;
"""

CLASSIFY_SQL = f"""
UPDATE s
SET s.action = CASE
    WHEN t.weather_id IS NULL THEN 'insert'
    WHEN NOT EXISTS (SELECT {_cols('s')} EXCEPT SELECT {_cols('t')}) THEN 'unchanged'
    WHEN s.extracted_at > t.extracted_at THEN 'update'
    WHEN s.extracted_at < t.extracted_at THEN 'stale'
    ELSE 'conflict'
END
FROM #src AS s
LEFT JOIN dbo.weather_clean AS t WITH (UPDLOCK, HOLDLOCK)
       ON t.city_id = s.city_id AND t.recorded_at = s.recorded_at;
"""

COUNT_ACTIONS_SQL = "SELECT action, COUNT(*) FROM #src GROUP BY action;"

UPDATE_SQL = """
UPDATE t
SET t.temperature_celsius   = s.temperature_celsius,
    t.relative_humidity_pct = s.relative_humidity_pct,
    t.precipitation_mm      = s.precipitation_mm,
    t.wind_speed_kmh        = s.wind_speed_kmh,
    t.weather_code          = s.weather_code,
    t.extracted_at          = s.extracted_at
FROM dbo.weather_clean AS t
INNER JOIN #src AS s ON s.city_id = t.city_id AND s.recorded_at = t.recorded_at
WHERE s.action = 'update';
"""

INSERT_SQL = """
INSERT INTO dbo.weather_clean (city_id, recorded_at, temperature_celsius,
    relative_humidity_pct, precipitation_mm, wind_speed_kmh, weather_code, extracted_at)
SELECT city_id, recorded_at, temperature_celsius, relative_humidity_pct,
       precipitation_mm, wind_speed_kmh, weather_code, extracted_at
FROM #src
WHERE action = 'insert';
"""


def validate_merge_source(connection: Optional[Connection] = None) -> bool:
    """Fail fast if staging is empty, has duplicate keys, or unknown cities."""
    with transaction(connection) as conn:
        total = conn.execute(text("SELECT COUNT(*) FROM dbo.staging_weather")).scalar_one()
        duplicates = conn.execute(
            text(
                """
                SELECT COUNT(*) FROM (
                    SELECT city_key, recorded_at FROM dbo.staging_weather
                    GROUP BY city_key, recorded_at HAVING COUNT(*) > 1
                ) AS d
                """
            )
        ).scalar_one()
        unknown = conn.execute(
            text(
                """
                SELECT COUNT(*) FROM dbo.staging_weather AS s
                LEFT JOIN dbo.cities AS c ON c.city_key = s.city_key
                WHERE c.city_id IS NULL
                """
            )
        ).scalar_one()

    if total == 0:
        raise IncrementalLoadError("dbo.staging_weather is empty; nothing to load.")
    if duplicates:
        raise IncrementalLoadError(f"Found {duplicates} duplicate (city_key, recorded_at) keys in staging.")
    if unknown:
        raise IncrementalLoadError(f"Found {unknown} staging rows with an unknown city_key.")
    return True


def run_incremental_load(
    connection: Optional[Connection] = None,
    conflict_policy: str = "skip",
) -> Dict[str, int]:
    """Load staging into weather_clean. Returns per-action counts.

    ``conflict_policy``: "skip" keeps the existing row and reports the conflict;
    "error" aborts (and rolls back) if any same-timestamp conflict exists.
    """
    if conflict_policy not in CONFLICT_POLICIES:
        raise ValueError(f"conflict_policy must be one of {CONFLICT_POLICIES}")

    with transaction(connection) as conn:
        acquire_pipeline_lock(conn)
        # Re-validate INSIDE the lock/transaction (no check-then-act gap).
        validate_merge_source(conn)

        # #src is transaction-scoped in practice: a failure rolls it back, and the
        # DROP-IF-EXISTS below also clears a leftover from an earlier failed call
        # on the same (caller-owned) connection.
        conn.execute(text(DROP_SRC_SQL))
        conn.execute(text(CREATE_SRC_SQL))
        conn.execute(text(FILL_SRC_SQL))
        conn.execute(text(CLASSIFY_SQL))
        counts = {a: n for a, n in conn.execute(text(COUNT_ACTIONS_SQL)).all()}

        conflicts = counts.get("conflict", 0)
        if conflicts and conflict_policy == "error":
            raise IncrementalLoadError(
                f"{conflicts} row(s) have the same extracted_at as the existing "
                "row but different values; load aborted (conflict_policy='error')."
            )

        conn.execute(text("SET NOCOUNT OFF"))
        updated = conn.execute(text(UPDATE_SQL)).rowcount
        inserted = conn.execute(text(INSERT_SQL)).rowcount
        if updated == -1: updated = counts.get("update", 0)
        if inserted == -1: inserted = counts.get("insert", 0)
        if updated != counts.get("update", 0) or inserted != counts.get("insert", 0):
            raise IncrementalLoadError(
                "Row counts changed between classification and write "
                f"(update {updated} vs {counts.get('update', 0)}, "
                f"insert {inserted} vs {counts.get('insert', 0)}); rolled back."
            )
        conn.execute(text(DROP_SRC_SQL))

        clean_total = conn.execute(text("SELECT COUNT(*) FROM dbo.weather_clean")).scalar_one()

    result = {
        "source_rows": sum(counts.values()),
        "inserted": inserted,
        "updated": updated,
        "unchanged": counts.get("unchanged", 0),
        "stale_skipped": counts.get("stale", 0),
        "conflicts": conflicts,
        "clean_total": int(clean_total),
    }
    if conflicts:
        logger.warning("%d same-timestamp conflict(s) skipped (existing rows kept).", conflicts)
    logger.info("Incremental load: %s", result)
    return result
