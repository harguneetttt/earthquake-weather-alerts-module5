#!/usr/bin/env python3
"""Transform normalized 3NF SQLite tables into the Gold Star Schema locally.

Mirrors the exact business logic, surrogate keys, and compound risk score formula
implemented in src/databricks/03_gold_star_schema.py so the Week 5 star schema
and analytical queries can be tested and verified locally without a Spark cluster.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import logging
import os
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("transform_star_local")

DEFAULT_DB_PATH = Path(os.getenv("SQLITE_DB_PATH", "landing_zone/earthquake_weather_3nf.db"))

STAR_SCHEMA_SQLITE_DDL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        INTEGER PRIMARY KEY,
    full_date       TEXT NOT NULL,
    year            INTEGER NOT NULL,
    quarter         INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    month_name      TEXT NOT NULL,
    day_of_month    INTEGER NOT NULL,
    day_of_week     INTEGER NOT NULL,
    day_name        TEXT NOT NULL,
    is_weekend      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_location (
    location_key        TEXT PRIMARY KEY,
    coord_key           TEXT NOT NULL,
    place_name          TEXT NOT NULL,
    region              TEXT,
    country_or_state    TEXT,
    latitude            REAL NOT NULL,
    longitude           REAL NOT NULL,
    hemisphere_ns       TEXT NOT NULL,
    hemisphere_ew       TEXT NOT NULL,
    depth_zone          TEXT NOT NULL,
    elevation_m         REAL,
    timezone            TEXT
);

CREATE TABLE IF NOT EXISTS dim_seismic_network (
    network_key     TEXT PRIMARY KEY,
    network_code    TEXT NOT NULL,
    network_name    TEXT NOT NULL,
    event_status    TEXT NOT NULL,
    mag_type        TEXT
);

CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_condition_key   TEXT PRIMARY KEY,
    wmo_code                INTEGER,
    condition_category      TEXT NOT NULL,
    condition_description   TEXT NOT NULL,
    severity_level          INTEGER NOT NULL,
    is_day                  INTEGER
);

CREATE TABLE IF NOT EXISTS dim_alert_tier (
    alert_tier_key      TEXT PRIMARY KEY,
    usgs_alert_level    TEXT NOT NULL,
    magnitude_band      TEXT NOT NULL,
    compound_risk_tier  TEXT NOT NULL,
    recommended_action  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_earthquake_weather_alerts (
    event_id                TEXT PRIMARY KEY,
    date_key                INTEGER NOT NULL REFERENCES dim_date(date_key),
    location_key            TEXT NOT NULL REFERENCES dim_location(location_key),
    network_key             TEXT NOT NULL REFERENCES dim_seismic_network(network_key),
    weather_condition_key   TEXT NOT NULL REFERENCES dim_weather_condition(weather_condition_key),
    alert_tier_key          TEXT NOT NULL REFERENCES dim_alert_tier(alert_tier_key),
    event_time_utc          TEXT NOT NULL,
    magnitude               REAL,
    depth_km                REAL,
    significance            INTEGER,
    felt_reports            INTEGER,
    tsunami_flag            INTEGER NOT NULL,
    temperature_c           REAL,
    apparent_temperature_c  REAL,
    relative_humidity_pct   REAL,
    precipitation_mm        REAL,
    wind_speed_kmh          REAL,
    compound_risk_score     REAL NOT NULL,
    is_severe_weather       INTEGER NOT NULL,
    is_significant_quake    INTEGER NOT NULL
);
"""


def short_hash(value: str) -> str:
    """Deterministic 16-char hash key matching Spark sha2(..., 256) prefix logic."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


def classify_depth_zone(depth_km: float | None) -> str:
    if depth_km is None:
        return "Unknown"
    if depth_km < 70.0:
        return "Shallow (<70 km)"
    if depth_km <= 300.0:
        return "Intermediate (70-300 km)"
    return "Deep (>300 km)"


def classify_magnitude_band(magnitude: float | None) -> str:
    if magnitude is None or magnitude < 2.0:
        return "Micro (<2.0)"
    if magnitude < 4.0:
        return "Minor (2.0-3.9)"
    if magnitude < 5.0:
        return "Light (4.0-4.9)"
    if magnitude < 6.0:
        return "Moderate (5.0-5.9)"
    return "Strong+ (6.0+)"


def compute_compound_risk(
    magnitude: float | None,
    depth_km: float | None,
    tsunami_flag: int,
    severity_level: int,
    precipitation_mm: float | None,
    wind_speed_kmh: float | None,
) -> tuple[float, str, str]:
    """Compute 0-100 compound geospatial risk score, tier, and recommended action."""
    mag_val = max(0.0, float(magnitude or 0.0))
    seismic_base = min(55.0, mag_val * 8.0)

    shallow_bonus = 0.0
    if depth_km is not None:
        if depth_km < 30.0:
            shallow_bonus = 10.0
        elif depth_km < 70.0:
            shallow_bonus = 5.0

    tsunami_bonus = 15.0 if tsunami_flag == 1 else 0.0
    seismic_score = min(70.0, seismic_base + shallow_bonus + tsunami_bonus)

    precip_val = max(0.0, float(precipitation_mm or 0.0))
    wind_val = max(0.0, float(wind_speed_kmh or 0.0))
    weather_score = min(
        30.0,
        (severity_level * 4.5) + min(6.0, precip_val * 0.6) + min(6.0, wind_val * 0.1),
    )

    total_score = round(min(100.0, seismic_score + weather_score), 2)

    if total_score >= 70.0:
        return (total_score, "CRITICAL", "Issue immediate multi-hazard emergency & tsunami/landslide dispatch")
    if total_score >= 45.0:
        return (total_score, "HIGH", "Escalate to regional response desk and monitor severe weather impact")
    if total_score >= 25.0:
        return (total_score, "MODERATE", "Log advisory alert and track aftershock & weather updates")
    return (total_score, "LOW", "Routine automated telemetry monitoring")


def transform_3nf_to_star_schema(db_path: Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Build and populate the Gold Star Schema tables inside the SQLite database."""
    if not db_path.exists():
        raise FileNotFoundError(f"3NF database not found at {db_path}. Run src/load_3nf.py first.")

    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        conn.executescript(STAR_SCHEMA_SQLITE_DDL)

        # Clear fact/dims for deterministic idempotent rebuild in local runner
        for tbl in (
            "fact_earthquake_weather_alerts",
            "dim_date",
            "dim_location",
            "dim_seismic_network",
            "dim_weather_condition",
            "dim_alert_tier",
        ):
            conn.execute(f"DELETE FROM {tbl}")

        rows = conn.execute(
            """
            SELECT
                e.event_id,
                e.network_code,
                sn.network_name,
                e.status_code,
                e.mag_type,
                e.depth_km,
                e.magnitude,
                e.event_time_utc,
                e.tsunami_flag,
                e.alert_level,
                e.significance,
                e.felt_reports,
                l.coord_key,
                l.place_name,
                l.region_parsed,
                l.country_or_state,
                l.latitude,
                l.longitude,
                l.elevation_m,
                l.timezone,
                w.wmo_code,
                wc.condition_category,
                wc.condition_description,
                wc.severity_level,
                w.temperature_c,
                w.apparent_temperature_c,
                w.relative_humidity_pct,
                w.precipitation_mm,
                w.wind_speed_kmh,
                w.is_day
            FROM earthquakes e
            JOIN locations l ON e.location_id = l.location_id
            JOIN seismic_networks sn ON e.network_code = sn.network_code
            LEFT JOIN weather_observations w ON e.event_id = w.event_id
            LEFT JOIN weather_codes wc ON w.wmo_code = wc.wmo_code
            """
        ).fetchall()

        for row in rows:
            dt = datetime.fromisoformat(row["event_time_utc"])
            date_key = int(dt.strftime("%Y%m%d"))
            spark_dow = ((dt.weekday() + 1) % 7) + 1  # 1=Sunday .. 7=Saturday
            is_weekend = 1 if dt.weekday() >= 5 else 0

            conn.execute(
                """
                INSERT OR IGNORE INTO dim_date (
                    date_key, full_date, year, quarter, month, month_name,
                    day_of_month, day_of_week, day_name, is_weekend
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    date_key,
                    dt.strftime("%Y-%m-%d"),
                    dt.year,
                    (dt.month - 1) // 3 + 1,
                    dt.month,
                    dt.strftime("%B"),
                    dt.day,
                    spark_dow,
                    dt.strftime("%A"),
                    is_weekend,
                ),
            )

            depth_zone = classify_depth_zone(row["depth_km"])
            location_key = short_hash(f"{row['coord_key']}|{depth_zone}")
            conn.execute(
                """
                INSERT OR IGNORE INTO dim_location (
                    location_key, coord_key, place_name, region, country_or_state,
                    latitude, longitude, hemisphere_ns, hemisphere_ew, depth_zone,
                    elevation_m, timezone
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    location_key,
                    row["coord_key"],
                    row["place_name"],
                    row["region_parsed"],
                    row["country_or_state"],
                    row["latitude"],
                    row["longitude"],
                    "N" if row["latitude"] >= 0 else "S",
                    "E" if row["longitude"] >= 0 else "W",
                    depth_zone,
                    row["elevation_m"],
                    row["timezone"],
                ),
            )

            mag_type = row["mag_type"] or "unknown"
            network_key = short_hash(f"{row['network_code']}|{row['status_code']}|{mag_type}")
            conn.execute(
                """
                INSERT OR IGNORE INTO dim_seismic_network (
                    network_key, network_code, network_name, event_status, mag_type
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    network_key,
                    row["network_code"],
                    row["network_name"],
                    row["status_code"],
                    mag_type,
                ),
            )

            wmo_code = row["wmo_code"]
            is_day = row["is_day"]
            if wmo_code is None:
                weather_condition_key = "UNKNOWN"
                cat = "Unavailable"
                desc = "Weather lookup not available"
                sev = 0
            else:
                weather_condition_key = f"{wmo_code}_{is_day if is_day is not None else 'U'}"
                cat = row["condition_category"] or "Other"
                desc = row["condition_description"] or f"WMO code {wmo_code}"
                sev = int(row["severity_level"] if row["severity_level"] is not None else 1)

            conn.execute(
                """
                INSERT OR IGNORE INTO dim_weather_condition (
                    weather_condition_key, wmo_code, condition_category,
                    condition_description, severity_level, is_day
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (weather_condition_key, wmo_code, cat, desc, sev, is_day),
            )

            risk_score, risk_tier, action = compute_compound_risk(
                magnitude=row["magnitude"],
                depth_km=row["depth_km"],
                tsunami_flag=row["tsunami_flag"],
                severity_level=sev,
                precipitation_mm=row["precipitation_mm"],
                wind_speed_kmh=row["wind_speed_kmh"],
            )
            usgs_alert = (row["alert_level"] or "none").lower()
            mag_band = classify_magnitude_band(row["magnitude"])
            alert_tier_key = f"{usgs_alert}|{mag_band}|{risk_tier}"

            conn.execute(
                """
                INSERT OR IGNORE INTO dim_alert_tier (
                    alert_tier_key, usgs_alert_level, magnitude_band,
                    compound_risk_tier, recommended_action
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (alert_tier_key, usgs_alert, mag_band, risk_tier, action),
            )

            is_severe_weather = (
                1
                if (
                    sev >= 3
                    or (row["precipitation_mm"] or 0.0) >= 5.0
                    or (row["wind_speed_kmh"] or 0.0) >= 40.0
                )
                else 0
            )
            is_significant_quake = (
                1
                if (
                    (row["magnitude"] or 0.0) >= 4.5
                    or row["tsunami_flag"] == 1
                    or (row["significance"] or 0) >= 600
                )
                else 0
            )

            conn.execute(
                """
                INSERT INTO fact_earthquake_weather_alerts (
                    event_id, date_key, location_key, network_key,
                    weather_condition_key, alert_tier_key, event_time_utc,
                    magnitude, depth_km, significance, felt_reports, tsunami_flag,
                    temperature_c, apparent_temperature_c, relative_humidity_pct,
                    precipitation_mm, wind_speed_kmh, compound_risk_score,
                    is_severe_weather, is_significant_quake
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row["event_id"],
                    date_key,
                    location_key,
                    network_key,
                    weather_condition_key,
                    alert_tier_key,
                    row["event_time_utc"],
                    row["magnitude"],
                    row["depth_km"],
                    row["significance"],
                    row["felt_reports"],
                    row["tsunami_flag"],
                    row["temperature_c"],
                    row["apparent_temperature_c"],
                    row["relative_humidity_pct"],
                    row["precipitation_mm"],
                    row["wind_speed_kmh"],
                    risk_score,
                    is_severe_weather,
                    is_significant_quake,
                ),
            )

        conn.commit()

        summary = {
            "fact_rows": conn.execute("SELECT COUNT(*) FROM fact_earthquake_weather_alerts").fetchone()[0],
            "dim_date_rows": conn.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0],
            "dim_location_rows": conn.execute("SELECT COUNT(*) FROM dim_location").fetchone()[0],
            "dim_network_rows": conn.execute("SELECT COUNT(*) FROM dim_seismic_network").fetchone()[0],
            "dim_weather_rows": conn.execute("SELECT COUNT(*) FROM dim_weather_condition").fetchone()[0],
            "dim_alert_tier_rows": conn.execute("SELECT COUNT(*) FROM dim_alert_tier").fetchone()[0],
        }
        top_events = [
            dict(r)
            for r in conn.execute(
                """
                SELECT f.event_id, l.place_name, f.magnitude, f.depth_km,
                       w.condition_description, f.temperature_c, f.compound_risk_score,
                       a.compound_risk_tier
                FROM fact_earthquake_weather_alerts f
                JOIN dim_location l ON f.location_key = l.location_key
                JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
                JOIN dim_alert_tier a ON f.alert_tier_key = a.alert_tier_key
                ORDER BY f.compound_risk_score DESC
                LIMIT 5
                """
            ).fetchall()
        ]
        summary["top_5_risk_events"] = top_events
        logger.info("Star Schema build complete: %s", {k: v for k, v in summary.items() if k != "top_5_risk_events"})
        return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Transform 3NF SQLite tables into Gold Star Schema.")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH, help="SQLite database path.")
    args = parser.parse_args()
    summary = transform_3nf_to_star_schema(args.db)
    print("\nTop 5 Compound Risk Events:")
    for evt in summary["top_5_risk_events"]:
        print(
            f"  - {evt['event_id']} | M{evt['magnitude']} | {evt['place_name']} | "
            f"{evt['condition_description']} ({evt['temperature_c']}°C) | "
            f"Risk={evt['compound_risk_score']} ({evt['compound_risk_tier']})"
        )


if __name__ == "__main__":
    main()
