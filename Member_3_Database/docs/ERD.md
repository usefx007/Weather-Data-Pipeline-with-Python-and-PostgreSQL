# Database ERD - WeatherDataWarehouse (pipeline tables)

```mermaid
erDiagram
    cities ||--o{ weather_clean  : "city_id"
    cities ||--o{ daily_summary  : "city_id"
    cities ||--o{ staging_weather : "city_key (logical, not an FK)"

    cities {
        int city_id PK
        nvarchar city_name
        varchar city_key UK
        decimal latitude
        decimal longitude
    }
    staging_weather {
        bigint staging_id PK
        nvarchar city
        varchar city_key
        datetimeoffset recorded_at
        decimal temperature_celsius
        decimal relative_humidity_pct
        decimal precipitation_mm
        decimal wind_speed_kmh
        int weather_code
        datetimeoffset extracted_at
    }
    weather_clean {
        bigint weather_id PK
        int city_id FK
        datetimeoffset recorded_at
        decimal temperature_celsius
        decimal relative_humidity_pct
        decimal precipitation_mm
        decimal wind_speed_kmh
        int weather_code
        datetimeoffset extracted_at
    }
    daily_summary {
        bigint summary_id PK
        int city_id FK
        date summary_date
        decimal avg_temperature
        decimal min_temperature
        decimal max_temperature
        decimal avg_humidity
        decimal total_precipitation
        decimal avg_wind_speed
    }
```

## Keys and constraints

| Table | Unique | Check constraints |
|---|---|---|
| cities | `UQ_cities_city_key (city_key)` | latitude -90..90, longitude -180..180 |
| staging_weather | none (see `sql/optional_03_staging_hardening.sql`) | none |
| weather_clean | `UQ_weather_city_time (city_id, recorded_at)` | humidity 0-100, precipitation >= 0, wind >= 0, weather_code 0-99 |
| daily_summary | `UQ_daily_city_date (city_id, summary_date)` | none |

Foreign keys: `weather_clean.city_id` and `daily_summary.city_id` -> `cities.city_id`.
Indexes: `IX_staging_weather_city_time (city_key, recorded_at)`, `IX_weather_recorded_at (recorded_at)`, `IX_daily_summary_date (summary_date)`; the unique constraints above also serve as the lookup indexes for the load and the summary.

Data flow: `staging_weather` (snapshot) -> `weather_clean` (history, keyed by city + hour) -> `daily_summary` (UTC day per city).

Note: scripts created before this version used system-generated names for primary/unique keys; the fresh-install script now names them explicitly. Behaviour is identical and no code depends on those names.
