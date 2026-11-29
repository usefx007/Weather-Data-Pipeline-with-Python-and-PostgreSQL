/*
    Automated Weather Data Pipeline - Member 3
    01_create_database.sql : database + schema (re-runnable, non-destructive)

    Behaviour
      * Creates WeatherDataWarehouse only if it does not exist. Database options
        (RECOVERY SIMPLE, PAGE_VERIFY CHECKSUM, AUTO_CLOSE OFF) are applied ONLY
        when the database is created here; an existing database is left as is.
      * Every table, index, key and constraint is created only if missing.
        Running the script twice changes nothing and never drops, truncates or
        alters existing objects or data.
      * No file paths: data/log files use the instance defaults.

    Requires: permission to CREATE DATABASE (first run) / CREATE TABLE.
    Run in SSMS or:  sqlcmd -S localhost -E -C -i 01_create_database.sql
*/
USE [master];
GO

IF DB_ID(N'WeatherDataWarehouse') IS NULL
BEGIN
    CREATE DATABASE [WeatherDataWarehouse];
    ALTER DATABASE [WeatherDataWarehouse] SET AUTO_CLOSE OFF;
    ALTER DATABASE [WeatherDataWarehouse] SET RECOVERY SIMPLE;
    ALTER DATABASE [WeatherDataWarehouse] SET PAGE_VERIFY CHECKSUM;
    PRINT 'Database WeatherDataWarehouse created.';
END
ELSE
    PRINT 'Database WeatherDataWarehouse already exists; settings left unchanged.';
GO

USE [WeatherDataWarehouse];
GO
SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
GO

-- ---------------------------------------------------------------- cities
IF OBJECT_ID(N'dbo.cities', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.cities (
        city_id    INT IDENTITY(1,1) NOT NULL,
        city_name  NVARCHAR(100)     NOT NULL,
        city_key   VARCHAR(50)       NOT NULL,
        latitude   DECIMAL(9,6)      NULL,
        longitude  DECIMAL(9,6)      NULL,
        CONSTRAINT PK_cities PRIMARY KEY CLUSTERED (city_id),
        CONSTRAINT UQ_cities_city_key UNIQUE NONCLUSTERED (city_key),
        CONSTRAINT CK_cities_latitude  CHECK (latitude  IS NULL OR (latitude  >= -90  AND latitude  <= 90)),
        CONSTRAINT CK_cities_longitude CHECK (longitude IS NULL OR (longitude >= -180 AND longitude <= 180))
    );
    PRINT 'Created dbo.cities';
END
GO

-- ------------------------------------------------------- staging_weather
IF OBJECT_ID(N'dbo.staging_weather', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.staging_weather (
        staging_id            BIGINT IDENTITY(1,1) NOT NULL,
        city                  NVARCHAR(100)        NOT NULL,
        city_key              VARCHAR(50)          NOT NULL,
        recorded_at           DATETIMEOFFSET(0)    NOT NULL,
        temperature_celsius   DECIMAL(5,2)         NULL,
        relative_humidity_pct DECIMAL(5,2)         NULL,
        precipitation_mm      DECIMAL(6,2)         NULL,
        wind_speed_kmh        DECIMAL(6,2)         NULL,
        weather_code          INT                  NULL,
        extracted_at          DATETIMEOFFSET(0)    NOT NULL,
        CONSTRAINT PK_staging_weather PRIMARY KEY CLUSTERED (staging_id)
    );
    PRINT 'Created dbo.staging_weather';
END
GO

-- --------------------------------------------------------- weather_clean
IF OBJECT_ID(N'dbo.weather_clean', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.weather_clean (
        weather_id            BIGINT IDENTITY(1,1) NOT NULL,
        city_id               INT                  NOT NULL,
        recorded_at           DATETIMEOFFSET(0)    NOT NULL,
        temperature_celsius   DECIMAL(5,2)         NULL,
        relative_humidity_pct DECIMAL(5,2)         NULL,
        precipitation_mm      DECIMAL(6,2)         NULL,
        wind_speed_kmh        DECIMAL(6,2)         NULL,
        weather_code          INT                  NULL,
        extracted_at          DATETIMEOFFSET(0)    NOT NULL,
        CONSTRAINT PK_weather_clean PRIMARY KEY CLUSTERED (weather_id),
        CONSTRAINT UQ_weather_city_time UNIQUE NONCLUSTERED (city_id, recorded_at),
        CONSTRAINT FK_weather_clean_cities FOREIGN KEY (city_id) REFERENCES dbo.cities (city_id),
        CONSTRAINT CK_weather_code          CHECK (weather_code IS NULL OR (weather_code >= 0 AND weather_code <= 99)),
        CONSTRAINT CK_weather_humidity      CHECK (relative_humidity_pct IS NULL OR (relative_humidity_pct >= 0 AND relative_humidity_pct <= 100)),
        CONSTRAINT CK_weather_precipitation CHECK (precipitation_mm IS NULL OR precipitation_mm >= 0),
        CONSTRAINT CK_weather_wind          CHECK (wind_speed_kmh IS NULL OR wind_speed_kmh >= 0)
    );
    PRINT 'Created dbo.weather_clean';
END
GO

-- --------------------------------------------------------- daily_summary
IF OBJECT_ID(N'dbo.daily_summary', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.daily_summary (
        summary_id          BIGINT IDENTITY(1,1) NOT NULL,
        city_id             INT                  NOT NULL,
        summary_date        DATE                 NOT NULL,
        avg_temperature     DECIMAL(5,2)         NULL,
        min_temperature     DECIMAL(5,2)         NULL,
        max_temperature     DECIMAL(5,2)         NULL,
        avg_humidity        DECIMAL(5,2)         NULL,
        total_precipitation DECIMAL(8,2)         NULL,
        avg_wind_speed      DECIMAL(6,2)         NULL,
        CONSTRAINT PK_daily_summary PRIMARY KEY CLUSTERED (summary_id),
        CONSTRAINT UQ_daily_city_date UNIQUE NONCLUSTERED (city_id, summary_date),
        CONSTRAINT FK_daily_summary_cities FOREIGN KEY (city_id) REFERENCES dbo.cities (city_id)
    );
    PRINT 'Created dbo.daily_summary';
END
GO

-- ------------------------------------------------------------ raw_weather
-- Present in the project schema; populated by Member 1's extraction path.
IF OBJECT_ID(N'dbo.raw_weather', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.raw_weather (
        raw_id       BIGINT IDENTITY(1,1) NOT NULL,
        city_id      INT                  NOT NULL,
        extracted_at DATETIMEOFFSET(0)    NOT NULL,
        source_file  NVARCHAR(500)        NOT NULL,
        raw_payload  NVARCHAR(MAX)        NOT NULL,
        CONSTRAINT PK_raw_weather PRIMARY KEY CLUSTERED (raw_id),
        CONSTRAINT FK_raw_weather_cities FOREIGN KEY (city_id) REFERENCES dbo.cities (city_id),
        CONSTRAINT CK_raw_weather_json CHECK (ISJSON(raw_payload) = 1)
    );
    PRINT 'Created dbo.raw_weather';
END
GO

-- --------------------------------------------------------------- indexes
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_daily_summary_date' AND object_id = OBJECT_ID(N'dbo.daily_summary'))
    CREATE NONCLUSTERED INDEX IX_daily_summary_date ON dbo.daily_summary (summary_date);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_staging_weather_city_time' AND object_id = OBJECT_ID(N'dbo.staging_weather'))
    CREATE NONCLUSTERED INDEX IX_staging_weather_city_time ON dbo.staging_weather (city_key, recorded_at);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_weather_recorded_at' AND object_id = OBJECT_ID(N'dbo.weather_clean'))
    CREATE NONCLUSTERED INDEX IX_weather_recorded_at ON dbo.weather_clean (recorded_at);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_raw_weather_city_extracted' AND object_id = OBJECT_ID(N'dbo.raw_weather'))
    CREATE NONCLUSTERED INDEX IX_raw_weather_city_extracted ON dbo.raw_weather (city_id, extracted_at);
GO

PRINT '01_create_database.sql finished.';
GO
