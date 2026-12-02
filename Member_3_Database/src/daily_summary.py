"""Daily aggregation: dbo.weather_clean -> dbo.daily_summary (UTC calendar days).

Aggregates are computed into a temp table typed exactly like the target
columns (so rounding is identical), classified as insert / update / unchanged
with a NULL-safe comparison, and only inserted/changed rows are written.
Re-running with unchanged data therefore writes nothing.
"""
from __future__ import annotations

import logging
from datetime import date
from typing import Dict, Optional

from sqlalchemy import text
from sqlalchemy.engine import Connection

from src.database import acquire_pipeline_lock, transaction

logger = logging.getLogger(__name__)

SUMMARY_COLUMNS = (
    "avg_temperature",
    "min_temperature",
    "max_temperature",
    "avg_humidity",
    "total_precipitation",
    "avg_wind_speed",
)


def _cols(prefix: str) -> str:
    return ", ".join(f"{prefix}.{c}" for c in SUMMARY_COLUMNS)


DROP_AGG_SQL = "IF OBJECT_ID('tempdb..#agg') IS NOT NULL DROP TABLE #agg;"

CREATE_AGG_SQL = """
CREATE TABLE #agg (
    city_id             INT          NOT NULL,
    summary_date        DATE         NOT NULL,
    avg_temperature     DECIMAL(5,2) NULL,
    min_temperature     DECIMAL(5,2) NULL,
    max_temperature     DECIMAL(5,2) NULL,
    avg_humidity        DECIMAL(5,2) NULL,
    total_precipitation DECIMAL(8,2) NULL,
    avg_wind_speed      DECIMAL(6,2) NULL,
    action              VARCHAR(10)  NULL,
    PRIMARY KEY (city_id, summary_date)
);
"""

# {where} is either empty or a sargable lower bound on recorded_at (UTC midnight).
FILL_AGG_SQL = """
INSERT INTO #agg (city_id, summary_date, avg_temperature, min_temperature,
                  max_temperature, avg_humidity, total_precipitation, avg_wind_speed)
SELECT city_id,
       CONVERT(DATE, SWITCHOFFSET(recorded_at, '+00:00')),
       AVG(temperature_celsius), MIN(temperature_celsius), MAX(temperature_celsius),
       AVG(relative_humidity_pct), SUM(precipitation_mm), AVG(wind_speed_kmh)
FROM dbo.weather_clean
{where}
GROUP BY city_id, CONVERT(DATE, SWITCHOFFSET(recorded_at, '+00:00'));
"""

CLASSIFY_SQL = f"""
UPDATE a
SET a.action = CASE
    WHEN d.summary_id IS NULL THEN 'insert'
    WHEN NOT EXISTS (SELECT {_cols('a')} EXCEPT SELECT
        d.avg_temperature, d.min_temperature, d.max_temperature,
        d.avg_humidity, d.total_precipitation, d.avg_wind_speed) THEN 'unchanged'
    ELSE 'update'
END
FROM #agg AS a
LEFT JOIN dbo.daily_summary AS d WITH (UPDLOCK, HOLDLOCK)
       ON d.city_id = a.city_id AND d.summary_date = a.summary_date;
"""

COUNT_ACTIONS_SQL = "SELECT action, COUNT(*) FROM #agg GROUP BY action;"

UPDATE_SQL = """
UPDATE d
SET d.avg_temperature     = a.avg_temperature,
    d.min_temperature     = a.min_temperature,
    d.max_temperature     = a.max_temperature,
    d.avg_humidity        = a.avg_humidity,
    d.total_precipitation = a.total_precipitation,
    d.avg_wind_speed      = a.avg_wind_speed
FROM dbo.daily_summary AS d
INNER JOIN #agg AS a ON a.city_id = d.city_id AND a.summary_date = d.summary_date
WHERE a.action = 'update';
"""

INSERT_SQL = """
INSERT INTO dbo.daily_summary (city_id, summary_date, avg_temperature, min_temperature,
    max_temperature, avg_humidity, total_precipitation, avg_wind_speed)
SELECT city_id, summary_date, avg_temperature, min_temperature,
       max_temperature, avg_humidity, total_precipitation, avg_wind_speed
FROM #agg
WHERE action = 'insert';
"""


def refresh_daily_summary(
    connection: Optional[Connection] = None,
    since_date: Optional[date] = None,
) -> Dict[str, int]:
    """Recompute daily summaries and write only new/changed days.

    ``since_date`` (a UTC date) limits the recomputation to readings at or after
    that day's 00:00 UTC, which is safe because summaries are whole UTC days.
    ``None`` recomputes everything (default; fine at this project's size).
    """
    params = {}
    where = ""
    if since_date is not None:
        where = "WHERE recorded_at >= CAST(:since AS DATETIMEOFFSET(0))"
        params["since"] = f"{since_date.isoformat()}T00:00:00+00:00"

    with transaction(connection) as conn:
        acquire_pipeline_lock(conn)

        conn.execute(text(DROP_AGG_SQL))
        conn.execute(text(CREATE_AGG_SQL))
        conn.execute(text(FILL_AGG_SQL.format(where=where)), params)
        conn.execute(text(CLASSIFY_SQL))
        counts = {a: n for a, n in conn.execute(text(COUNT_ACTIONS_SQL)).all()}

        conn.execute(text("SET NOCOUNT OFF"))
        updated = conn.execute(text(UPDATE_SQL)).rowcount
        inserted = conn.execute(text(INSERT_SQL)).rowcount
        if updated == -1: updated = counts.get("update", 0)
        if inserted == -1: inserted = counts.get("insert", 0)
        if updated != counts.get("update", 0) or inserted != counts.get("insert", 0):
            raise RuntimeError(
                "Daily summary row counts changed between classification and write; rolled back."
            )
        conn.execute(text(DROP_AGG_SQL))

        total = conn.execute(text("SELECT COUNT(*) FROM dbo.daily_summary")).scalar_one()

    result = {
        "days_computed": sum(counts.values()),
        "inserted": inserted,
        "updated": updated,
        "unchanged": counts.get("unchanged", 0),
        "summary_total": int(total),
    }
    logger.info("Daily summary refresh: %s", result)
    return result
