/*
    OPTIONAL hardening for dbo.staging_weather (NOT required by the pipeline).

    The Python layer already rejects duplicate keys and out-of-range values
    before they reach staging. This script makes the database enforce the same
    rules. Review it with the team before running; nothing in src/ depends on it.

    Safe behaviour: it refuses to run (THROW) if existing staging rows would
    violate a rule, and it never deletes data. It does not touch other tables.
*/
USE [WeatherDataWarehouse];
GO
SET XACT_ABORT ON;
GO

IF EXISTS (
    SELECT 1 FROM dbo.staging_weather
    GROUP BY city_key, recorded_at HAVING COUNT(*) > 1
)
    THROW 50001, 'dbo.staging_weather contains duplicate (city_key, recorded_at) rows. Resolve them first.', 1;

IF EXISTS (
    SELECT 1 FROM dbo.staging_weather
    WHERE relative_humidity_pct < 0 OR relative_humidity_pct > 100
       OR precipitation_mm < 0 OR wind_speed_kmh < 0
       OR weather_code < 0 OR weather_code > 99
)
    THROW 50002, 'dbo.staging_weather contains out-of-range values. Resolve them first.', 1;
GO

-- Duplicate prevention at the database level (replaces the non-unique helper index).
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'UX_staging_weather_city_time' AND object_id = OBJECT_ID(N'dbo.staging_weather'))
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX UX_staging_weather_city_time
        ON dbo.staging_weather (city_key, recorded_at);
    PRINT 'Created UX_staging_weather_city_time';
END
GO

IF OBJECT_ID(N'dbo.CK_staging_humidity', N'C') IS NULL
    ALTER TABLE dbo.staging_weather WITH CHECK ADD CONSTRAINT CK_staging_humidity
        CHECK (relative_humidity_pct IS NULL OR (relative_humidity_pct >= 0 AND relative_humidity_pct <= 100));
IF OBJECT_ID(N'dbo.CK_staging_precipitation', N'C') IS NULL
    ALTER TABLE dbo.staging_weather WITH CHECK ADD CONSTRAINT CK_staging_precipitation
        CHECK (precipitation_mm IS NULL OR precipitation_mm >= 0);
IF OBJECT_ID(N'dbo.CK_staging_wind', N'C') IS NULL
    ALTER TABLE dbo.staging_weather WITH CHECK ADD CONSTRAINT CK_staging_wind
        CHECK (wind_speed_kmh IS NULL OR wind_speed_kmh >= 0);
IF OBJECT_ID(N'dbo.CK_staging_weather_code', N'C') IS NULL
    ALTER TABLE dbo.staging_weather WITH CHECK ADD CONSTRAINT CK_staging_weather_code
        CHECK (weather_code IS NULL OR (weather_code >= 0 AND weather_code <= 99));
GO
PRINT '03_optional_staging_hardening.sql finished.';
GO
