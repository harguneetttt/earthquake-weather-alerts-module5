-- =============================================================================
-- Week 4 Deliverable: Normalized (3NF) Relational Schema
-- Domain: Track A - Earthquake & Weather Alerts (Geospatial Data)
-- Compatible with SQLite 3.35+ (local execution) and ANSI SQL / PostgreSQL
-- =============================================================================

PRAGMA foreign_keys = ON;

-- 1. Reference entity: Seismic reporting networks (eliminates transitive dependency on network metadata)
CREATE TABLE IF NOT EXISTS seismic_networks (
    network_code        TEXT PRIMARY KEY,
    network_name        TEXT NOT NULL,
    description         TEXT
);

-- 2. Reference entity: USGS event review statuses
CREATE TABLE IF NOT EXISTS event_statuses (
    status_code         TEXT PRIMARY KEY,
    description         TEXT NOT NULL
);

-- 3. Reference entity: WMO weather interpretation codes
CREATE TABLE IF NOT EXISTS weather_codes (
    wmo_code                INTEGER PRIMARY KEY,
    condition_category      TEXT NOT NULL,
    condition_description   TEXT NOT NULL,
    severity_level          INTEGER NOT NULL CHECK (severity_level BETWEEN 0 AND 4)
);

-- 4. Entity: Geospatial locations (deduplicated by rounded coordinate key)
CREATE TABLE IF NOT EXISTS locations (
    location_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    coord_key           TEXT NOT NULL UNIQUE,
    place_name          TEXT NOT NULL,
    region_parsed       TEXT,
    country_or_state    TEXT,
    latitude            REAL NOT NULL CHECK (latitude BETWEEN -90.0 AND 90.0),
    longitude           REAL NOT NULL CHECK (longitude BETWEEN -180.0 AND 180.0),
    elevation_m         REAL,
    timezone            TEXT,
    timezone_abbr       TEXT,
    utc_offset_seconds  INTEGER
);

-- 5. Core fact-like operational entity: Earthquake events
CREATE TABLE IF NOT EXISTS earthquakes (
    event_id            TEXT PRIMARY KEY,
    network_code        TEXT NOT NULL REFERENCES seismic_networks(network_code),
    status_code         TEXT NOT NULL REFERENCES event_statuses(status_code),
    location_id         INTEGER NOT NULL REFERENCES locations(location_id),
    depth_km            REAL,
    magnitude           REAL,
    mag_type            TEXT,
    event_time_utc      TEXT NOT NULL,
    updated_time_utc    TEXT NOT NULL,
    tsunami_flag        INTEGER NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    alert_level         TEXT,
    significance        INTEGER,
    felt_reports        INTEGER,
    cdi                 REAL,
    mmi                 REAL,
    nst                 INTEGER,
    dmin                REAL,
    rms                 REAL,
    gap                 REAL,
    detail_url          TEXT,
    usgs_url            TEXT,
    event_type          TEXT NOT NULL DEFAULT 'earthquake',
    record_hash         TEXT NOT NULL,
    ingested_at_utc     TEXT NOT NULL
);

-- 6. Entity: Weather observations linked to earthquake event and location
CREATE TABLE IF NOT EXISTS weather_observations (
    observation_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id                TEXT NOT NULL REFERENCES earthquakes(event_id) ON DELETE CASCADE,
    location_id             INTEGER NOT NULL REFERENCES locations(location_id),
    wmo_code                INTEGER REFERENCES weather_codes(wmo_code),
    observed_time_utc       TEXT NOT NULL,
    interval_seconds        INTEGER,
    temperature_c           REAL,
    apparent_temperature_c  REAL,
    relative_humidity_pct   REAL CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm        REAL CHECK (precipitation_mm >= 0),
    wind_speed_kmh          REAL CHECK (wind_speed_kmh >= 0),
    is_day                  INTEGER CHECK (is_day IN (0, 1)),
    fetched_at_utc          TEXT NOT NULL,
    UNIQUE (event_id, observed_time_utc)
);

-- 7. Operational audit table: Ingestion run history
CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id              INTEGER PRIMARY KEY AUTOINCREMENT,
    feed_name           TEXT NOT NULL,
    feed_url            TEXT NOT NULL,
    generated_at_utc    TEXT,
    feature_count       INTEGER NOT NULL DEFAULT 0,
    inserted_count      INTEGER NOT NULL DEFAULT 0,
    updated_count       INTEGER NOT NULL DEFAULT 0,
    skipped_count       INTEGER NOT NULL DEFAULT 0,
    weather_loaded      INTEGER NOT NULL DEFAULT 0,
    status              TEXT NOT NULL,
    ingested_at_utc     TEXT NOT NULL
);

-- Indexes for common query & join patterns
CREATE INDEX IF NOT EXISTS idx_earthquakes_event_time ON earthquakes(event_time_utc);
CREATE INDEX IF NOT EXISTS idx_earthquakes_magnitude ON earthquakes(magnitude);
CREATE INDEX IF NOT EXISTS idx_earthquakes_location ON earthquakes(location_id);
CREATE INDEX IF NOT EXISTS idx_weather_event_id ON weather_observations(event_id);
CREATE INDEX IF NOT EXISTS idx_weather_wmo_code ON weather_observations(wmo_code);

-- =============================================================================
-- Seed static lookup rows
-- =============================================================================

INSERT OR IGNORE INTO event_statuses (status_code, description) VALUES
    ('automatic', 'Automatically determined by seismic processing systems'),
    ('reviewed', 'Reviewed and verified by a human seismologist'),
    ('deleted', 'Retracted or merged duplicate event by USGS'),
    ('unknown', 'Status not provided by upstream feed');

INSERT OR IGNORE INTO seismic_networks (network_code, network_name, description) VALUES
    ('us', 'USGS National Earthquake Information Center', 'Global and US national seismic monitoring network'),
    ('ak', 'Alaska Earthquake Center', 'Regional seismic network for Alaska'),
    ('ci', 'Southern California Seismic Network', 'Caltech/USGS Southern California network'),
    ('nc', 'Northern California Seismic System', 'USGS/UC Berkeley Northern California network'),
    ('hv', 'Hawaiian Volcano Observatory', 'Volcanic and seismic monitoring in Hawaii'),
    ('nn', 'Nevada Seismological Laboratory', 'Regional seismic network for Nevada and Eastern California'),
    ('pr', 'Puerto Rico Seismic Network', 'Caribbean and Puerto Rico monitoring'),
    ('tx', 'Texas Seismological Network', 'TexNet regional monitoring'),
    ('uw', 'Pacific Northwest Seismic Network', 'Washington and Oregon regional network'),
    ('uu', 'University of Utah Seismograph Stations', 'Intermountain West seismic network'),
    ('ok', 'Oklahoma Geological Survey', 'Oklahoma regional seismic network'),
    ('mb', 'Montana Bureau of Mines and Geology', 'Montana regional seismic network'),
    ('se', 'Center for Earthquake Research and Information', 'Central and Southeastern US seismic network'),
    ('av', 'Alaska Volcano Observatory', 'Volcanic seismic monitoring in Alaska'),
    ('nm', 'New Madrid Seismic Network', 'Central US seismic monitoring');

INSERT OR IGNORE INTO weather_codes (wmo_code, condition_category, condition_description, severity_level) VALUES
    (0,  'Clear',         'Clear sky', 0),
    (1,  'Clear',         'Mainly clear', 0),
    (2,  'Cloudy',        'Partly cloudy', 0),
    (3,  'Cloudy',        'Overcast', 1),
    (45, 'Fog',           'Fog', 1),
    (48, 'Fog',           'Depositing rime fog', 2),
    (51, 'Drizzle',       'Light drizzle', 1),
    (53, 'Drizzle',       'Moderate drizzle', 1),
    (55, 'Drizzle',       'Dense drizzle', 2),
    (56, 'Freezing Rain', 'Light freezing drizzle', 2),
    (57, 'Freezing Rain', 'Dense freezing drizzle', 3),
    (61, 'Rain',          'Slight rain', 1),
    (63, 'Rain',          'Moderate rain', 2),
    (65, 'Rain',          'Heavy rain', 3),
    (66, 'Freezing Rain', 'Light freezing rain', 3),
    (67, 'Freezing Rain', 'Heavy freezing rain', 4),
    (71, 'Snow',          'Slight snow fall', 2),
    (73, 'Snow',          'Moderate snow fall', 2),
    (75, 'Snow',          'Heavy snow fall', 3),
    (77, 'Snow',          'Snow grains', 2),
    (80, 'Showers',       'Slight rain showers', 1),
    (81, 'Showers',       'Moderate rain showers', 2),
    (82, 'Showers',       'Violent rain showers', 4),
    (85, 'Snow Showers',  'Slight snow showers', 2),
    (86, 'Snow Showers',  'Heavy snow showers', 3),
    (95, 'Thunderstorm',  'Thunderstorm (slight or moderate)', 3),
    (96, 'Thunderstorm',  'Thunderstorm with slight hail', 4),
    (99, 'Thunderstorm',  'Thunderstorm with heavy hail', 4);

