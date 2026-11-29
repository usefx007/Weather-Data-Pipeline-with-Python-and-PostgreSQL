USE [WeatherDataWarehouse];
GO

CREATE OR ALTER VIEW dbo.vw_daily_avg_temperature AS
SELECT
    c.city_id,
    c.city_name,
    ds.summary_date,
    ds.avg_temperature
FROM dbo.daily_summary AS ds
INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id;
GO

CREATE OR ALTER VIEW dbo.vw_daily_min_max_temperature AS
SELECT
    c.city_id,
    c.city_name,
    ds.summary_date,
    ds.min_temperature,
    ds.max_temperature,
    CAST(ds.max_temperature - ds.min_temperature AS DECIMAL(6,2)) AS temperature_range
FROM dbo.daily_summary AS ds
INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id;
GO

CREATE OR ALTER VIEW dbo.vw_temperature_moving_avg_7d AS
WITH daily AS (
    SELECT
        c.city_id,
        c.city_name,
        ds.summary_date,
        ds.avg_temperature
    FROM dbo.daily_summary AS ds
    INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id
    WHERE ds.avg_temperature IS NOT NULL
)
SELECT
    city_id,
    city_name,
    summary_date,
    avg_temperature,
    CAST(
        AVG(avg_temperature) OVER (
            PARTITION BY city_id
            ORDER BY summary_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS DECIMAL(6,2)
    ) AS moving_avg_7d,
    COUNT(*) OVER (
        PARTITION BY city_id
        ORDER BY summary_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS days_in_window
FROM daily;
GO

CREATE OR ALTER VIEW dbo.vw_daily_precipitation AS
SELECT
    c.city_id,
    c.city_name,
    ds.summary_date,
    COALESCE(ds.total_precipitation, 0) AS total_precipitation
FROM dbo.daily_summary AS ds
INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id;
GO

CREATE OR ALTER VIEW dbo.vw_precipitation_statistics AS
SELECT
    city_id,
    city_name,
    COUNT(*) AS total_days,
    SUM(CASE WHEN total_precipitation > 0 THEN 1 ELSE 0 END) AS rainy_days,
    CAST(100.0 * SUM(CASE WHEN total_precipitation > 0 THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(5,2)) AS rainy_days_pct,
    CAST(SUM(total_precipitation) AS DECIMAL(10,2)) AS total_precipitation,
    CAST(AVG(total_precipitation) AS DECIMAL(8,2)) AS avg_daily_precipitation,
    CAST(MAX(total_precipitation) AS DECIMAL(8,2)) AS max_daily_precipitation
FROM dbo.vw_daily_precipitation
GROUP BY city_id, city_name;
GO

CREATE OR ALTER VIEW dbo.vw_humidity_analysis AS
WITH daily AS (
    SELECT
        c.city_id,
        c.city_name,
        ds.summary_date,
        ds.avg_humidity
    FROM dbo.daily_summary AS ds
    INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id
    WHERE ds.avg_humidity IS NOT NULL
)
SELECT
    city_id,
    city_name,
    summary_date,
    avg_humidity,
    CASE
        WHEN avg_humidity < 30 THEN 'Dry'
        WHEN avg_humidity < 60 THEN 'Comfortable'
        WHEN avg_humidity < 80 THEN 'Humid'
        ELSE 'Very Humid'
    END AS humidity_level,
    RANK() OVER (PARTITION BY city_id ORDER BY avg_humidity DESC) AS humidity_rank
FROM daily;
GO

CREATE OR ALTER VIEW dbo.vw_day_over_day_changes AS
WITH daily AS (
    SELECT
        c.city_id,
        c.city_name,
        ds.summary_date,
        ds.avg_temperature
    FROM dbo.daily_summary AS ds
    INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id
    WHERE ds.avg_temperature IS NOT NULL
),
lagged AS (
    SELECT
        city_id,
        city_name,
        summary_date,
        avg_temperature,
        LAG(avg_temperature) OVER (PARTITION BY city_id ORDER BY summary_date) AS previous_day_temperature
    FROM daily
)
SELECT
    city_id,
    city_name,
    summary_date,
    avg_temperature,
    previous_day_temperature,
    CAST(avg_temperature - previous_day_temperature AS DECIMAL(6,2)) AS temperature_change,
    CAST(100.0 * (avg_temperature - previous_day_temperature) / NULLIF(ABS(previous_day_temperature), 0) AS DECIMAL(8,2)) AS temperature_change_pct
FROM lagged;
GO

CREATE OR ALTER VIEW dbo.vw_monthly_trends AS
WITH monthly AS (
    SELECT
        c.city_id,
        c.city_name,
        DATEFROMPARTS(YEAR(ds.summary_date), MONTH(ds.summary_date), 1) AS month_start,
        AVG(ds.avg_temperature) AS avg_temperature,
        MIN(ds.min_temperature) AS min_temperature,
        MAX(ds.max_temperature) AS max_temperature,
        AVG(ds.avg_humidity) AS avg_humidity,
        SUM(COALESCE(ds.total_precipitation, 0)) AS total_precipitation,
        AVG(ds.avg_wind_speed) AS avg_wind_speed,
        COUNT(*) AS days_count
    FROM dbo.daily_summary AS ds
    INNER JOIN dbo.cities AS c ON c.city_id = ds.city_id
    GROUP BY c.city_id, c.city_name, DATEFROMPARTS(YEAR(ds.summary_date), MONTH(ds.summary_date), 1)
)
SELECT
    city_id,
    city_name,
    month_start,
    days_count,
    CAST(avg_temperature AS DECIMAL(6,2)) AS avg_temperature,
    min_temperature,
    max_temperature,
    CAST(avg_humidity AS DECIMAL(6,2)) AS avg_humidity,
    CAST(total_precipitation AS DECIMAL(10,2)) AS total_precipitation,
    CAST(avg_wind_speed AS DECIMAL(6,2)) AS avg_wind_speed,
    CAST(avg_temperature - LAG(avg_temperature) OVER (PARTITION BY city_id ORDER BY month_start) AS DECIMAL(6,2)) AS temperature_change_vs_prev_month
FROM monthly;
GO

CREATE OR ALTER VIEW dbo.vw_extreme_days AS
WITH ranked AS (
    SELECT
        city_id,
        city_name,
        summary_date,
        avg_temperature,
        ROW_NUMBER() OVER (PARTITION BY city_id ORDER BY avg_temperature DESC) AS hottest_rank,
        ROW_NUMBER() OVER (PARTITION BY city_id ORDER BY avg_temperature ASC) AS coldest_rank
    FROM dbo.vw_daily_avg_temperature
    WHERE avg_temperature IS NOT NULL
)
SELECT city_id, city_name, summary_date, avg_temperature, 'Hottest' AS category, hottest_rank AS rank_position
FROM ranked
WHERE hottest_rank <= 5
UNION ALL
SELECT city_id, city_name, summary_date, avg_temperature, 'Coldest' AS category, coldest_rank AS rank_position
FROM ranked
WHERE coldest_rank <= 5;
GO
