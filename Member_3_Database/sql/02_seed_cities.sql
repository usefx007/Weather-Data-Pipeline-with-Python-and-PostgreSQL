/*
    Seed the five project cities. Safe to run repeatedly: existing city_key
    values are never duplicated or modified.
*/
USE [WeatherDataWarehouse];
GO
SET NOCOUNT ON;
SET XACT_ABORT ON;
GO

BEGIN TRY
    BEGIN TRANSACTION;

    INSERT INTO dbo.cities (city_name, city_key)
    SELECT source.city_name, source.city_key
    FROM (VALUES
        (N'Cairo',      'cairo'),
        (N'Alexandria', 'alexandria'),
        (N'Mansoura',   'mansoura'),
        (N'Aswan',      'aswan'),
        (N'Port Said',  'port_said')
    ) AS source (city_name, city_key)
    WHERE NOT EXISTS (SELECT 1 FROM dbo.cities AS target WHERE target.city_key = source.city_key);

    COMMIT TRANSACTION;
    PRINT 'City seed completed successfully.';
END TRY
BEGIN CATCH
    IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
    THROW;
END CATCH;
GO

SELECT city_id, city_name, city_key, latitude, longitude FROM dbo.cities ORDER BY city_id;
GO
