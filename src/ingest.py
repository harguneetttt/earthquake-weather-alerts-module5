#!/usr/bin/env python3
"""API ingestion pipeline for USGS Earthquake GeoJSON feeds and Open-Meteo weather data.

Fetches real-time seismic events from the approved USGS v1.0 GeoJSON Summary API,
enriches each valid coordinate with current weather conditions from Open-Meteo,
applies exponential backoff with jitter for rate-limit and transient-error resilience,
and persists raw snapshots to the local landing zone.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("ingest")

VALID_USGS_FEEDS = frozenset(
    {
        "significant_hour",
        "4.5_hour",
        "2.5_hour",
        "1.0_hour",
        "all_hour",
        "significant_day",
        "4.5_day",
        "2.5_day",
        "1.0_day",
        "all_day",
        "significant_week",
        "4.5_week",
        "2.5_week",
        "1.0_week",
        "all_week",
        "significant_month",
        "4.5_month",
        "2.5_month",
        "1.0_month",
        "all_month",
    }
)

OPEN_METEO_CURRENT_VARS = (
    "temperature_2m,"
    "relative_humidity_2m,"
    "apparent_temperature,"
    "is_day,"
    "precipitation,"
    "weather_code,"
    "wind_speed_10m"
)

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


@dataclass(frozen=True)
class IngestConfig:
    """Runtime configuration for API ingestion."""

    usgs_feed: str = os.getenv("USGS_FEED", "all_day")
    usgs_base_url: str = os.getenv(
        "USGS_BASE_URL",
        "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary",
    )
    open_meteo_url: str = os.getenv(
        "OPEN_METEO_URL",
        "https://api.open-meteo.com/v1/forecast",
    )
    landing_zone_dir: Path = Path(os.getenv("LANDING_ZONE_DIR", "landing_zone"))
    max_weather_lookups: int = int(os.getenv("MAX_WEATHER_LOOKUPS", "50"))
    coordinate_precision: int = int(os.getenv("WEATHER_COORDINATE_PRECISION", "2"))
    timeout_seconds: int = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "15"))
    max_retries: int = int(os.getenv("MAX_RETRIES", "4"))
    backoff_base_seconds: float = float(os.getenv("BACKOFF_BASE_SECONDS", "1.5"))
    request_delay_seconds: float = 0.15
    min_magnitude: float | None = None
    save_sample: bool = False


class IngestionError(RuntimeError):
    """Raised when an upstream API request fails permanently after retries."""


def compute_backoff_seconds(
    attempt: int,
    base_seconds: float,
    retry_after_header: str | None = None,
    cap_seconds: float = 60.0,
) -> float:
    """Calculate sleep duration using Retry-After when valid, else exponential backoff with jitter."""
    if retry_after_header:
        try:
            retry_after = float(retry_after_header.strip())
            if retry_after >= 0:
                return min(retry_after, cap_seconds)
        except ValueError:
            pass

    exponential = min(cap_seconds, base_seconds * (2**attempt))
    jitter = random.uniform(0.0, 0.5 * base_seconds)
    return min(cap_seconds, exponential + jitter)


def fetch_json_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
    timeout_seconds: int = 15,
    max_retries: int = 4,
    backoff_base_seconds: float = 1.5,
) -> dict[str, Any]:
    """Perform an HTTP GET and return parsed JSON with retries for rate limits and transient errors."""
    last_error: Exception | None = None

    for attempt in range(max_retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout_seconds)

            if response.status_code in RETRYABLE_STATUS_CODES:
                wait_seconds = compute_backoff_seconds(
                    attempt=attempt,
                    base_seconds=backoff_base_seconds,
                    retry_after_header=response.headers.get("Retry-After"),
                )
                if attempt == max_retries:
                    raise IngestionError(
                        f"Exhausted retries ({max_retries}) for {url}: HTTP {response.status_code}"
                    )
                logger.warning(
                    "HTTP %s from %s (attempt %d/%d). Sleeping %.2fs before retry.",
                    response.status_code,
                    url,
                    attempt + 1,
                    max_retries + 1,
                    wait_seconds,
                )
                time.sleep(wait_seconds)
                continue

            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise IngestionError(f"Expected JSON object from {url}, got {type(payload).__name__}")
            return payload

        except (requests.Timeout, requests.ConnectionError, ValueError) as exc:
            last_error = exc
            if attempt == max_retries:
                break
            wait_seconds = compute_backoff_seconds(attempt=attempt, base_seconds=backoff_base_seconds)
            logger.warning(
                "Request error for %s (%s) on attempt %d/%d. Retrying in %.2fs.",
                url,
                exc,
                attempt + 1,
                max_retries + 1,
                wait_seconds,
            )
            time.sleep(wait_seconds)
        except requests.HTTPError as exc:
            raise IngestionError(f"Non-retryable HTTP error for {url}: {exc}") from exc

    raise IngestionError(f"Failed to fetch JSON from {url} after {max_retries + 1} attempts: {last_error}")


def validate_usgs_geojson(payload: dict[str, Any]) -> None:
    """Validate essential GeoJSON FeatureCollection structure returned by USGS."""
    if payload.get("type") != "FeatureCollection":
        raise ValueError(f"Unexpected USGS payload type: {payload.get('type')!r}")
    if not isinstance(payload.get("features"), list):
        raise ValueError("USGS payload missing 'features' list")
    if not isinstance(payload.get("metadata"), dict):
        raise ValueError("USGS payload missing 'metadata' object")


def extract_coordinates(feature: dict[str, Any]) -> tuple[float, float, float | None] | None:
    """Return (latitude, longitude, depth_km) from a USGS GeoJSON feature, or None if invalid."""
    geometry = feature.get("geometry") or {}
    coords = geometry.get("coordinates")
    if not isinstance(coords, list) or len(coords) < 2:
        return None

    try:
        longitude = float(coords[0])
        latitude = float(coords[1])
        depth_km = float(coords[2]) if len(coords) > 2 and coords[2] is not None else None
    except (TypeError, ValueError):
        return None

    if not (-90.0 <= latitude <= 90.0 and -180.0 <= longitude <= 180.0):
        return None
    return latitude, longitude, depth_km


def build_usgs_feed_url(config: IngestConfig) -> str:
    """Construct and validate the USGS summary GeoJSON feed URL."""
    if config.usgs_feed not in VALID_USGS_FEEDS:
        raise ValueError(
            f"Invalid USGS feed {config.usgs_feed!r}. Valid options: {sorted(VALID_USGS_FEEDS)}"
        )
    return f"{config.usgs_base_url.rstrip('/')}/{config.usgs_feed}.geojson"


def fetch_weather_for_coordinates(
    session: requests.Session,
    latitude: float,
    longitude: float,
    config: IngestConfig,
) -> dict[str, Any]:
    """Fetch current weather snapshot from Open-Meteo for a given lat/lon."""
    params = {
        "latitude": round(latitude, 4),
        "longitude": round(longitude, 4),
        "current": OPEN_METEO_CURRENT_VARS,
        "timezone": "auto",
    }
    return fetch_json_with_retry(
        session=session,
        url=config.open_meteo_url,
        params=params,
        timeout_seconds=config.timeout_seconds,
        max_retries=config.max_retries,
        backoff_base_seconds=config.backoff_base_seconds,
    )


def enrich_earthquakes_with_weather(
    session: requests.Session,
    usgs_payload: dict[str, Any],
    config: IngestConfig,
) -> dict[str, Any]:
    """Enrich USGS earthquake features with Open-Meteo current weather using grid caching."""
    features: list[dict[str, Any]] = usgs_payload.get("features", [])

    if config.min_magnitude is not None:
        features = [
            feat
            for feat in features
            if (feat.get("properties") or {}).get("mag") is not None
            and float((feat.get("properties") or {})["mag"]) >= config.min_magnitude
        ]

    # Prioritize highest magnitude and significance so rate-limit caps cover critical events first.
    prioritized_features = sorted(
        features,
        key=lambda f: (
            float((f.get("properties") or {}).get("mag") or -999.0),
            int((f.get("properties") or {}).get("sig") or 0),
        ),
        reverse=True,
    )

    weather_cache: dict[tuple[float, float], dict[str, Any]] = {}
    weather_api_calls = 0
    weather_cache_hits = 0
    weather_failures = 0
    enriched_events: list[dict[str, Any]] = []

    for feature in prioritized_features:
        coords = extract_coordinates(feature)
        weather_payload: dict[str, Any] | None = None
        weather_status = "skipped_invalid_coords"

        if coords is not None:
            lat, lon, _ = coords
            grid_key = (
                round(lat, config.coordinate_precision),
                round(lon, config.coordinate_precision),
            )

            if grid_key in weather_cache:
                weather_payload = weather_cache[grid_key]
                weather_status = "ok_cached"
                weather_cache_hits += 1
            elif weather_api_calls < config.max_weather_lookups:
                try:
                    weather_payload = fetch_weather_for_coordinates(
                        session=session,
                        latitude=grid_key[0],
                        longitude=grid_key[1],
                        config=config,
                    )
                    weather_cache[grid_key] = weather_payload
                    weather_api_calls += 1
                    weather_status = "ok_live"
                    if config.request_delay_seconds > 0:
                        time.sleep(config.request_delay_seconds)
                except IngestionError as exc:
                    weather_failures += 1
                    weather_status = f"error: {exc}"
                    logger.warning("Weather lookup failed for %s: %s", grid_key, exc)
            else:
                weather_status = "skipped_lookup_cap"

        event_bytes = json.dumps(feature, sort_keys=True).encode("utf-8")
        enriched_events.append(
            {
                "event_id": feature.get("id"),
                "usgs_feature": feature,
                "usgs_record_sha256": hashlib.sha256(event_bytes).hexdigest(),
                "weather_lookup_status": weather_status,
                "open_meteo_weather": weather_payload,
            }
        )

    ingested_at = datetime.now(timezone.utc).isoformat()
    return {
        "ingestion_metadata": {
            "ingested_at_utc": ingested_at,
            "usgs_feed": config.usgs_feed,
            "usgs_feed_url": build_usgs_feed_url(config),
            "usgs_metadata": usgs_payload.get("metadata", {}),
            "total_usgs_features": len(usgs_payload.get("features", [])),
            "filtered_features_count": len(enriched_events),
            "weather_api_calls": weather_api_calls,
            "weather_cache_hits": weather_cache_hits,
            "weather_failures": weather_failures,
            "coordinate_grid_precision": config.coordinate_precision,
        },
        "events": enriched_events,
    }


def write_landing_files(
    usgs_payload: dict[str, Any],
    enriched_payload: dict[str, Any],
    config: IngestConfig,
) -> tuple[Path, Path]:
    """Persist raw USGS GeoJSON and enriched earthquake+weather JSON to landing_zone."""
    config.landing_zone_dir.mkdir(parents=True, exist_ok=True)
    timestamp_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    raw_path = config.landing_zone_dir / f"usgs_earthquakes_{config.usgs_feed}_{timestamp_slug}.geojson"
    enriched_path = (
        config.landing_zone_dir / f"enriched_earthquake_weather_{config.usgs_feed}_{timestamp_slug}.json"
    )

    raw_path.write_text(json.dumps(usgs_payload, indent=2), encoding="utf-8")
    enriched_path.write_text(json.dumps(enriched_payload, indent=2), encoding="utf-8")

    if config.save_sample:
        sample_raw = config.landing_zone_dir / "sample_usgs_earthquakes.geojson"
        sample_enriched = config.landing_zone_dir / "sample_earthquake_weather.json"
        sample_raw.write_text(json.dumps(usgs_payload, indent=2), encoding="utf-8")
        sample_enriched.write_text(json.dumps(enriched_payload, indent=2), encoding="utf-8")
        logger.info("Updated sample files: %s and %s", sample_raw, sample_enriched)

    return raw_path, enriched_path


def run_ingestion(config: IngestConfig) -> tuple[Path, Path, dict[str, Any]]:
    """Execute end-to-end ingestion from USGS and Open-Meteo and return output file paths."""
    usgs_url = build_usgs_feed_url(config)
    logger.info("Fetching USGS earthquake feed: %s", usgs_url)

    with requests.Session() as session:
        session.headers.update(
            {
                "User-Agent": "Module5-EarthquakeWeatherPlatform/1.0 (educational-data-pipeline)",
                "Accept": "application/json",
            }
        )
        usgs_payload = fetch_json_with_retry(
            session=session,
            url=usgs_url,
            timeout_seconds=config.timeout_seconds,
            max_retries=config.max_retries,
            backoff_base_seconds=config.backoff_base_seconds,
        )
        validate_usgs_geojson(usgs_payload)
        logger.info(
            "Fetched %d earthquake features from USGS.",
            len(usgs_payload.get("features", [])),
        )

        enriched_payload = enrich_earthquakes_with_weather(
            session=session,
            usgs_payload=usgs_payload,
            config=config,
        )

    raw_path, enriched_path = write_landing_files(usgs_payload, enriched_payload, config)
    meta = enriched_payload["ingestion_metadata"]
    logger.info(
        "Ingestion complete. Saved %s & %s (events=%d, weather_calls=%d, cache_hits=%d, failures=%d)",
        raw_path,
        enriched_path,
        meta["filtered_features_count"],
        meta["weather_api_calls"],
        meta["weather_cache_hits"],
        meta["weather_failures"],
    )
    return raw_path, enriched_path, enriched_payload


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest USGS earthquake GeoJSON feeds and enrich with Open-Meteo weather data."
    )
    parser.add_argument(
        "--feed",
        default=os.getenv("USGS_FEED", "all_day"),
        choices=sorted(VALID_USGS_FEEDS),
        help="USGS summary feed name (default: all_day).",
    )
    parser.add_argument(
        "--max-weather",
        type=int,
        default=int(os.getenv("MAX_WEATHER_LOOKUPS", "50")),
        help="Maximum unique Open-Meteo coordinate lookups per run (default: 50).",
    )
    parser.add_argument(
        "--min-mag",
        type=float,
        default=None,
        help="Optional minimum magnitude filter.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(os.getenv("LANDING_ZONE_DIR", "landing_zone")),
        help="Landing zone output directory (default: landing_zone).",
    )
    parser.add_argument(
        "--save-sample",
        action="store_true",
        help="Also write stable sample_usgs_earthquakes.geojson and sample_earthquake_weather.json.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = IngestConfig(
        usgs_feed=args.feed,
        max_weather_lookups=args.max_weather,
        min_magnitude=args.min_mag,
        landing_zone_dir=args.output_dir,
        save_sample=args.save_sample,
    )
    run_ingestion(config)


if __name__ == "__main__":
    main()

