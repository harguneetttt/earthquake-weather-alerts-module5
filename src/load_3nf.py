#!/usr/bin/env python3
"""Load raw enriched earthquake + weather JSON from landing_zone into the 3NF relational schema.

Implements idempotent deduplication and upsert semantics using event_id, updated_time_utc,
and SHA-256 record hashes, plus post-load data quality assertions.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import logging
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("load_3nf")

DEFAULT_SCHEMA_PATH = Path("sql/create_tables.sql")
DEFAULT_DB_PATH = Path(os.getenv("SQLITE_DB_PATH", "landing_zone/earthquake_weather_3nf.db"))


def ms_to_iso_utc(epoch_ms: int | float | None) -> str | None:
    """Convert Unix epoch milliseconds to ISO-8601 UTC string."""
    if epoch_ms is None:
        return None
    return datetime.fromtimestamp(float(epoch_ms) / 1000.0, tz=timezone.utc).isoformat()


def parse_place_components(place: str | None) -> tuple[str, str | None, str | None]:
    """Extract (place_name, region_parsed, country_or_state) from USGS place strings.

    Example: '12 km NW of Anchorage, Alaska' -> ('12 km NW of Anchorage, Alaska', 'Anchorage', 'Alaska').
    """
    if not place:
        return ("Unknown Location", None, None)

    clean_place = place.strip()
    if "," in clean_place:
        left, right = clean_place.rsplit(",", 1)
        country_or_state = right.strip() or None
        if " of " in left:
            region = left.split(" of ", 1)[1].strip() or None
        else:
            region = left.strip() or None
        return (clean_place, region, country_or_state)

    return (clean_place, clean_place, None)


def initialize_database(conn: sqlite3.Connection, schema_path: Path) -> None:
    """Create 3NF tables and seed static lookup tables."""
    ddl_sql = schema_path.read_text(encoding="utf-8")
    conn.executescript(ddl_sql)
    conn.commit()


def ensure_network_exists(conn: sqlite3.Connection, network_code: str) -> str:
    """Insert unknown regional seismic networks on-the-fly so FK integrity never breaks."""
    code = (network_code or "unknown").strip().lower()
    conn.execute(
        """
        INSERT OR IGNORE INTO seismic_networks (network_code, network_name, description)
        VALUES (?, ?, ?)
        """,
        (code, f"Seismic Network ({code.upper()})", "Auto-registered from USGS feed"),
    )
    return code


def ensure_status_exists(conn: sqlite3.Connection, status_code: str | None) -> str:
    """Validate/register USGS event status."""
    code = (status_code or "unknown").strip().lower()
    conn.execute(
        """
        INSERT OR IGNORE INTO event_statuses (status_code, description)
        VALUES (?, ?)
        """,
        (code, f"Auto-registered status: {code}"),
    )
    return code


def ensure_wmo_code_exists(conn: sqlite3.Connection, wmo_code: int | None) -> int | None:
    """Ensure foreign key existence for any unexpected WMO weather code."""
    if wmo_code is None:
        return None
    code_int = int(wmo_code)
    conn.execute(
        """
        INSERT OR IGNORE INTO weather_codes (wmo_code, condition_category, condition_description, severity_level)
        VALUES (?, 'Other', ?, 1)
        """,
        (code_int, f"WMO weather code {code_int}"),
    )
    return code_int


def upsert_location(
    conn: sqlite3.Connection,
    latitude: float,
    longitude: float,
    place: str | None,
    weather_payload: dict[str, Any] | None,
) -> int:
    """Insert or enrich a normalized location keyed by rounded coordinate pair."""
    coord_key = f"{latitude:.4f},{longitude:.4f}"
    place_name, region_parsed, country_or_state = parse_place_components(place)

    elevation_m = weather_payload.get("elevation") if weather_payload else None
    tz_name = weather_payload.get("timezone") if weather_payload else None
    tz_abbr = weather_payload.get("timezone_abbreviation") if weather_payload else None
    utc_offset = weather_payload.get("utc_offset_seconds") if weather_payload else None

    conn.execute(
        """
        INSERT INTO locations (
            coord_key, place_name, region_parsed, country_or_state,
            latitude, longitude, elevation_m, timezone, timezone_abbr, utc_offset_seconds
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(coord_key) DO UPDATE SET
            elevation_m = COALESCE(excluded.elevation_m, locations.elevation_m),
            timezone = COALESCE(excluded.timezone, locations.timezone),
            timezone_abbr = COALESCE(excluded.timezone_abbr, locations.timezone_abbr),
            utc_offset_seconds = COALESCE(excluded.utc_offset_seconds, locations.utc_offset_seconds)
        """,
        (
            coord_key,
            place_name,
            region_parsed,
            country_or_state,
            latitude,
            longitude,
            elevation_m,
            tz_name,
            tz_abbr,
            utc_offset,
        ),
    )
    row = conn.execute("SELECT location_id FROM locations WHERE coord_key = ?", (coord_key,)).fetchone()
    return int(row[0])


def upsert_earthquake_and_weather(
    conn: sqlite3.Connection,
    event_record: dict[str, Any],
    ingested_at_utc: str,
) -> tuple[str, int]:
    """Upsert one earthquake event + optional weather observation.

    Returns (action, weather_inserted_count) where action is 'inserted', 'updated', or 'skipped'.
    """
    feature = event_record.get("usgs_feature") or {}
    event_id = event_record.get("event_id") or feature.get("id")
    if not event_id:
        return ("skipped", 0)

    props = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or []
    if len(coords) < 2:
        return ("skipped", 0)

    longitude = float(coords[0])
    latitude = float(coords[1])
    depth_km = float(coords[2]) if len(coords) > 2 and coords[2] is not None else None

    if not (-90.0 <= latitude <= 90.0 and -180.0 <= longitude <= 180.0):
        return ("skipped", 0)

    event_time_utc = ms_to_iso_utc(props.get("time"))
    updated_time_utc = ms_to_iso_utc(props.get("updated")) or event_time_utc
    if not event_time_utc or not updated_time_utc:
        return ("skipped", 0)

    record_hash = event_record.get("usgs_record_sha256") or hashlib.sha256(
        json.dumps(feature, sort_keys=True).encode("utf-8")
    ).hexdigest()

    weather_payload = event_record.get("open_meteo_weather")
    network_code = ensure_network_exists(conn, props.get("net") or "unknown")
    status_code = ensure_status_exists(conn, props.get("status"))
    location_id = upsert_location(conn, latitude, longitude, props.get("place"), weather_payload)

    existing = conn.execute(
        "SELECT updated_time_utc, record_hash FROM earthquakes WHERE event_id = ?",
        (event_id,),
    ).fetchone()

    action = "inserted"
    if existing is not None:
        existing_updated, existing_hash = existing
        # Deduplication rule: skip if identical payload or older update timestamp
        if existing_hash == record_hash or updated_time_utc < existing_updated:
            action = "skipped"
        else:
            action = "updated"

    if action in ("inserted", "updated"):
        conn.execute(
            """
            INSERT INTO earthquakes (
                event_id, network_code, status_code, location_id,
                depth_km, magnitude, mag_type, event_time_utc, updated_time_utc,
                tsunami_flag, alert_level, significance, felt_reports,
                cdi, mmi, nst, dmin, rms, gap,
                detail_url, usgs_url, event_type, record_hash, ingested_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                network_code = excluded.network_code,
                status_code = excluded.status_code,
                location_id = excluded.location_id,
                depth_km = excluded.depth_km,
                magnitude = excluded.magnitude,
                mag_type = excluded.mag_type,
                event_time_utc = excluded.event_time_utc,
                updated_time_utc = excluded.updated_time_utc,
                tsunami_flag = excluded.tsunami_flag,
                alert_level = excluded.alert_level,
                significance = excluded.significance,
                felt_reports = excluded.felt_reports,
                cdi = excluded.cdi,
                mmi = excluded.mmi,
                nst = excluded.nst,
                dmin = excluded.dmin,
                rms = excluded.rms,
                gap = excluded.gap,
                detail_url = excluded.detail_url,
                usgs_url = excluded.usgs_url,
                event_type = excluded.event_type,
                record_hash = excluded.record_hash,
                ingested_at_utc = excluded.ingested_at_utc
            """,
            (
                event_id,
                network_code,
                status_code,
                location_id,
                depth_km,
                props.get("mag"),
                props.get("magType"),
                event_time_utc,
                updated_time_utc,
                1 if props.get("tsunami") else 0,
                props.get("alert"),
                props.get("sig"),
                props.get("felt"),
                props.get("cdi"),
                props.get("mmi"),
                props.get("nst"),
                props.get("dmin"),
                props.get("rms"),
                props.get("gap"),
                props.get("detail"),
                props.get("url"),
                props.get("type") or "earthquake",
                record_hash,
                ingested_at_utc,
            ),
        )

    weather_inserted = 0
    current_weather = (weather_payload or {}).get("current")
    if isinstance(current_weather, dict) and current_weather.get("time"):
        wmo_code = ensure_wmo_code_exists(conn, current_weather.get("weather_code"))
        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO weather_observations (
                event_id, location_id, wmo_code, observed_time_utc,
                interval_seconds, temperature_c, apparent_temperature_c,
                relative_humidity_pct, precipitation_mm, wind_speed_kmh,
                is_day, fetched_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                location_id,
                wmo_code,
                current_weather.get("time"),
                current_weather.get("interval"),
                current_weather.get("temperature_2m"),
                current_weather.get("apparent_temperature"),
                current_weather.get("relative_humidity_2m"),
                current_weather.get("precipitation"),
                current_weather.get("wind_speed_10m"),
                current_weather.get("is_day"),
                ingested_at_utc,
            ),
        )
        weather_inserted = cursor.rowcount

    return (action, weather_inserted)


def run_data_quality_checks(conn: sqlite3.Connection) -> dict[str, int]:
    """Run relational integrity and domain checks on loaded 3NF tables."""
    fk_violations = conn.execute("PRAGMA foreign_key_check").fetchall()
    if fk_violations:
        raise RuntimeError(f"Foreign key integrity violations found: {fk_violations}")

    invalid_coords = conn.execute(
        """
        SELECT COUNT(*) FROM locations
        WHERE latitude < -90 OR latitude > 90 OR longitude < -180 OR longitude > 180
        """
    ).fetchone()[0]
    if invalid_coords > 0:
        raise RuntimeError(f"Found {invalid_coords} locations with out-of-range coordinates")

    duplicate_events = conn.execute(
        """
        SELECT COUNT(*) FROM (
            SELECT event_id FROM earthquakes GROUP BY event_id HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]
    if duplicate_events > 0:
        raise RuntimeError(f"Found {duplicate_events} duplicate earthquake event_ids")

    return {
        "earthquakes_total": conn.execute("SELECT COUNT(*) FROM earthquakes").fetchone()[0],
        "locations_total": conn.execute("SELECT COUNT(*) FROM locations").fetchone()[0],
        "weather_observations_total": conn.execute("SELECT COUNT(*) FROM weather_observations").fetchone()[0],
        "seismic_networks_total": conn.execute("SELECT COUNT(*) FROM seismic_networks").fetchone()[0],
    }


def load_enriched_json_to_3nf(
    json_path: Path,
    db_path: Path = DEFAULT_DB_PATH,
    schema_path: Path = DEFAULT_SCHEMA_PATH,
) -> dict[str, Any]:
    """Load an enriched landing-zone JSON file into the 3NF SQLite database."""
    payload = json.loads(json_path.read_text(encoding="utf-8"))
    meta = payload.get("ingestion_metadata") or {}
    usgs_meta = meta.get("usgs_metadata") or {}
    events = payload.get("events") or []
    ingested_at = meta.get("ingested_at_utc") or datetime.now(timezone.utc).isoformat()

    db_path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        with conn:
            conn.execute("PRAGMA foreign_keys = ON;")
            initialize_database(conn, schema_path)

            counts = {"inserted": 0, "updated": 0, "skipped": 0, "weather_loaded": 0}
            for event in events:
                action, weather_added = upsert_earthquake_and_weather(conn, event, ingested_at)
                counts[action] += 1
                counts["weather_loaded"] += weather_added

            conn.execute(
                """
                INSERT INTO ingestion_runs (
                    feed_name, feed_url, generated_at_utc, feature_count,
                    inserted_count, updated_count, skipped_count, weather_loaded,
                    status, ingested_at_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'SUCCESS', ?)
                """,
                (
                    meta.get("usgs_feed", "unknown"),
                    meta.get("usgs_feed_url", "unknown"),
                    ms_to_iso_utc(usgs_meta.get("generated")),
                    len(events),
                    counts["inserted"],
                    counts["updated"],
                    counts["skipped"],
                    counts["weather_loaded"],
                    ingested_at,
                ),
            )
            dq_summary = run_data_quality_checks(conn)

    result = {**counts, **dq_summary, "db_path": str(db_path)}
    logger.info("3NF load complete: %s", result)
    return result


def resolve_latest_enriched_file(landing_dir: Path) -> Path:
    """Find the most recent enriched JSON file or fallback to sample_earthquake_weather.json."""
    candidates = sorted(
        landing_dir.glob("enriched_earthquake_weather_*.json"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if candidates:
        return candidates[0]
    sample_path = landing_dir / "sample_earthquake_weather.json"
    if sample_path.exists():
        return sample_path
    raise FileNotFoundError(
        f"No enriched JSON files found in {landing_dir}. Run src/ingest.py first."
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load raw enriched JSON into 3NF SQLite tables.")
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Path to enriched JSON file (defaults to latest file in landing_zone/).",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB_PATH,
        help="Target SQLite database path.",
    )
    parser.add_argument(
        "--schema",
        type=Path,
        default=DEFAULT_SCHEMA_PATH,
        help="Path to 3NF DDL SQL script.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    input_path = args.input or resolve_latest_enriched_file(Path(os.getenv("LANDING_ZONE_DIR", "landing_zone")))
    logger.info("Loading %s into %s", input_path, args.db)
    load_enriched_json_to_3nf(json_path=input_path, db_path=args.db, schema_path=args.schema)


if __name__ == "__main__":
    main()
