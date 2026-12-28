# Normalized Schema (3NF) — Entity-Relationship Diagram

This relational schema models the **USGS Earthquake** and **Open-Meteo Weather** ingestion pipeline in **Third Normal Form (3NF)** inside [create_tables.sql](file:///Users/harguneet/Module5/sql/create_tables.sql).

## ER Diagram

```mermaid
erDiagram
    SEISMIC_NETWORKS ||--o{ EARTHQUAKES : "reports"
    EVENT_STATUSES ||--o{ EARTHQUAKES : "classifies"
    LOCATIONS ||--o{ EARTHQUAKES : "occurs_at"
    LOCATIONS ||--o{ WEATHER_OBSERVATIONS : "measured_at"
    EARTHQUAKES ||--o{ WEATHER_OBSERVATIONS : "enriched_with"
    WEATHER_CODES ||--o{ WEATHER_OBSERVATIONS : "categorizes"

    SEISMIC_NETWORKS {
        TEXT network_code PK
        TEXT network_name
        TEXT description
    }

    EVENT_STATUSES {
        TEXT status_code PK
        TEXT description
    }

    WEATHER_CODES {
        INTEGER wmo_code PK
        TEXT condition_category
        TEXT condition_description
        INTEGER severity_level
    }

    LOCATIONS {
        INTEGER location_id PK
        TEXT coord_key UK
        TEXT place_name
        TEXT region_parsed
        TEXT country_or_state
        REAL latitude
        REAL longitude
        REAL elevation_m
        TEXT timezone
        TEXT timezone_abbr
        INTEGER utc_offset_seconds
    }

    EARTHQUAKES {
        TEXT event_id PK
        TEXT network_code FK
        TEXT status_code FK
        INTEGER location_id FK
        REAL depth_km
        REAL magnitude
        TEXT mag_type
        TEXT event_time_utc
        TEXT updated_time_utc
        INTEGER tsunami_flag
        TEXT alert_level
        INTEGER significance
        INTEGER felt_reports
        REAL cdi
        REAL mmi
        INTEGER nst
        REAL dmin
        REAL rms
        REAL gap
        TEXT detail_url
        TEXT usgs_url
        TEXT event_type
        TEXT record_hash
        TEXT ingested_at_utc
    }

    WEATHER_OBSERVATIONS {
        INTEGER observation_id PK
        TEXT event_id FK
        INTEGER location_id FK
        INTEGER wmo_code FK
        TEXT observed_time_utc
        INTEGER interval_seconds
        REAL temperature_c
        REAL apparent_temperature_c
        REAL relative_humidity_pct
        REAL precipitation_mm
        REAL wind_speed_kmh
        INTEGER is_day
        TEXT fetched_at_utc
    }

    INGESTION_RUNS {
        INTEGER run_id PK
        TEXT feed_name
        TEXT feed_url
        TEXT generated_at_utc
        INTEGER feature_count
        INTEGER inserted_count
        INTEGER updated_count
        INTEGER skipped_count
        INTEGER weather_loaded
        TEXT status
        TEXT ingested_at_utc
    }
```

## Normalization Rationale (1NF → 2NF → 3NF)

1. **First Normal Form (1NF):**
   - Flattens the nested GeoJSON `geometry.coordinates` array (`[longitude, latitude, depth_km]`) and nested `properties` / `open_meteo_weather.current` JSON objects into atomic scalar columns.
   - Separates repeating weather observations per event into `weather_observations`.
2. **Second Normal Form (2NF):**
   - Every table uses a single-column primary key (`event_id`, `location_id`, `network_code`, `status_code`, `wmo_code`, `observation_id`, `run_id`), ensuring all non-key attributes depend on the full primary key.
3. **Third Normal Form (3NF):**
   - **No transitive dependencies:**
     - `timezone`, `timezone_abbr`, `utc_offset_seconds`, `elevation_m`, and parsed region fields depend on `location_id` (coordinates), not on `event_id` — isolated in `locations`.
     - `network_name` and `description` depend on `network_code`, not on `event_id` — isolated in `seismic_networks`.
     - `condition_category`, `condition_description`, and `severity_level` depend on `wmo_code`, not on `observation_id` — isolated in `weather_codes`.
     - Status descriptions depend on `status_code` — isolated in `event_statuses`.

