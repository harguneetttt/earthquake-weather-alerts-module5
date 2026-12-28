-- =============================================================================
-- Week 5 Deliverable: Gold Layer Star Schema (Databricks Delta Lake DDL)
-- Domain: Track A - Earthquake & Weather Alerts (Geospatial Data)
-- =============================================================================
-- Usage in Databricks SQL (replace catalog/schema if customized):
--   CREATE SCHEMA IF NOT EXISTS workspace.earthquake_weather_gold;
--   USE SCHEMA workspace.earthquake_weather_gold;

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        INT         NOT NULL COMMENT 'Surrogate key in YYYYMMDD format',
    full_date       DATE        NOT NULL,
    year            INT         NOT NULL,
    quarter         INT         NOT NULL,
    month           INT         NOT NULL,
    month_name      STRING      NOT NULL,
    day_of_month    INT         NOT NULL,
    day_of_week     INT         NOT NULL COMMENT '1=Sunday .. 7=Saturday (Spark dayofweek)',
    day_name        STRING      NOT NULL,
    is_weekend      BOOLEAN     NOT NULL
) USING DELTA
COMMENT 'Conformed calendar date dimension';

CREATE TABLE IF NOT EXISTS dim_location (
    location_key        STRING      NOT NULL COMMENT 'Deterministic hash key on coord_key + depth_zone',
    coord_key           STRING      NOT NULL,
    place_name          STRING      NOT NULL,
    region              STRING,
    country_or_state    STRING,
    latitude            DOUBLE      NOT NULL,
    longitude           DOUBLE      NOT NULL,
    hemisphere_ns       STRING      NOT NULL,
    hemisphere_ew       STRING      NOT NULL,
    depth_zone          STRING      NOT NULL,
    elevation_m         DOUBLE,
    timezone            STRING
) USING DELTA
COMMENT 'Geospatial epicenter and elevation dimension';

CREATE TABLE IF NOT EXISTS dim_seismic_network (
    network_key     STRING      NOT NULL COMMENT 'Deterministic hash key on network_code, event_status, mag_type',
    network_code    STRING      NOT NULL,
    network_name    STRING      NOT NULL,
    event_status    STRING      NOT NULL,
    mag_type        STRING
) USING DELTA
COMMENT 'Reporting seismic network and review status dimension';

CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_condition_key   STRING  NOT NULL COMMENT 'Composite key <wmo_code>_<is_day> or UNKNOWN',
    wmo_code                INT,
    condition_category      STRING  NOT NULL,
    condition_description   STRING  NOT NULL,
    severity_level          INT     NOT NULL,
    is_day                  INT
) USING DELTA
COMMENT 'WMO weather condition classification dimension';

CREATE TABLE IF NOT EXISTS dim_alert_tier (
    alert_tier_key      STRING  NOT NULL COMMENT 'Composite key of usgs_alert_level, magnitude_band, compound_risk_tier',
    usgs_alert_level    STRING  NOT NULL,
    magnitude_band      STRING  NOT NULL,
    compound_risk_tier  STRING  NOT NULL,
    recommended_action  STRING  NOT NULL
) USING DELTA
COMMENT 'Combined seismic + meteorological hazard tier dimension';

CREATE TABLE IF NOT EXISTS fact_earthquake_weather_alerts (
    event_id                STRING      NOT NULL COMMENT 'Natural USGS event identifier (grain = 1 row per event)',
    date_key                INT         NOT NULL,
    location_key            STRING      NOT NULL,
    network_key             STRING      NOT NULL,
    weather_condition_key   STRING      NOT NULL,
    alert_tier_key          STRING      NOT NULL,
    event_time_utc          TIMESTAMP   NOT NULL,
    magnitude               DOUBLE,
    depth_km                DOUBLE,
    significance            INT,
    felt_reports            INT,
    tsunami_flag            INT         NOT NULL,
    temperature_c           DOUBLE,
    apparent_temperature_c  DOUBLE,
    relative_humidity_pct   DOUBLE,
    precipitation_mm        DOUBLE,
    wind_speed_kmh          DOUBLE,
    compound_risk_score     DOUBLE      NOT NULL COMMENT '0-100 composite earthquake + severe weather hazard index',
    is_severe_weather       INT         NOT NULL,
    is_significant_quake    INT         NOT NULL
) USING DELTA
PARTITIONED BY (date_key)
COMMENT 'Central Gold fact table for Earthquake & Weather Alert analytics';

