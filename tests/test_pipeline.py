#!/usr/bin/env python3
"""Unit and integration tests for ingestion, deduplication, 3NF loading, and Star Schema logic."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import requests

from src.ingest import (
    IngestConfig,
    compute_backoff_seconds,
    enrich_earthquakes_with_weather,
    extract_coordinates,
    fetch_json_with_retry,
    validate_usgs_geojson,
)
from src.load_3nf import load_enriched_json_to_3nf
from src.transform_star_local import compute_compound_risk, transform_3nf_to_star_schema


def make_sample_feature(
    event_id: str = "us7000test1",
    mag: float = 5.2,
    place: str = "15 km NE of Hilo, Hawaii",
    lon: float = -155.08,
    lat: float = 19.72,
    depth: float = 12.5,
    updated_ms: int = 1760000100000,
    status: str = "reviewed",
    tsunami: int = 0,
) -> dict:
    return {
        "type": "Feature",
        "id": event_id,
        "properties": {
            "mag": mag,
            "place": place,
            "time": 1760000000000,
            "updated": updated_ms,
            "tsunami": tsunami,
            "sig": 420,
            "net": "hv",
            "status": status,
            "magType": "ml",
            "alert": "green",
            "felt": 14,
            "cdi": 3.8,
            "mmi": 4.1,
            "type": "earthquake",
            "url": f"https://earthquake.usgs.gov/earthquakes/eventpage/{event_id}",
        },
        "geometry": {
            "type": "Point",
            "coordinates": [lon, lat, depth],
        },
    }


class TestIngestResilience(unittest.TestCase):
    def test_validate_usgs_geojson_and_coordinates(self) -> None:
        payload = {
            "type": "FeatureCollection",
            "metadata": {"generated": 1760000000000, "count": 1},
            "features": [make_sample_feature()],
        }
        validate_usgs_geojson(payload)
        self.assertEqual(extract_coordinates(payload["features"][0]), (19.72, -155.08, 12.5))
        self.assertIsNone(extract_coordinates({"geometry": {"coordinates": [250.0, 10.0, 5.0]}}))

    def test_compute_backoff_respects_retry_after(self) -> None:
        self.assertEqual(compute_backoff_seconds(attempt=0, base_seconds=2.0, retry_after_header="7"), 7.0)
        wait = compute_backoff_seconds(attempt=2, base_seconds=1.0, retry_after_header="invalid")
        self.assertGreaterEqual(wait, 4.0)
        self.assertLessEqual(wait, 4.5)

    @patch("src.ingest.time.sleep", return_value=None)
    def test_fetch_json_with_retry_handles_429(self, _mock_sleep: MagicMock) -> None:
        rate_limited = MagicMock(spec=requests.Response)
        rate_limited.status_code = 429
        rate_limited.headers = {"Retry-After": "1"}

        ok_resp = MagicMock(spec=requests.Response)
        ok_resp.status_code = 200
        ok_resp.headers = {}
        ok_resp.json.return_value = {"status": "ok"}

        session = MagicMock(spec=requests.Session)
        session.get.side_effect = [rate_limited, ok_resp]

        result = fetch_json_with_retry(session, "https://example.com/api", max_retries=2)
        self.assertEqual(result, {"status": "ok"})
        self.assertEqual(session.get.call_count, 2)

    @patch("src.ingest.time.sleep", return_value=None)
    @patch("src.ingest.fetch_weather_for_coordinates")
    def test_coordinate_grid_cache_deduplicates_weather_calls(
        self,
        mock_weather: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        mock_weather.return_value = {
            "elevation": 20.0,
            "timezone": "Pacific/Honolulu",
            "timezone_abbreviation": "HST",
            "utc_offset_seconds": -36000,
            "current": {
                "time": "2026-11-28T10:00",
                "interval": 900,
                "temperature_2m": 25.1,
                "apparent_temperature": 26.0,
                "relative_humidity_2m": 72,
                "precipitation": 0.0,
                "weather_code": 1,
                "wind_speed_10m": 12.0,
                "is_day": 1,
            },
        }
        usgs_payload = {
            "type": "FeatureCollection",
            "metadata": {"generated": 1760000000000},
            "features": [
                make_sample_feature(event_id="eq1", lat=19.721, lon=-155.081),
                make_sample_feature(event_id="eq2", lat=19.724, lon=-155.084),
            ],
        }
        cfg = IngestConfig(coordinate_precision=2, max_weather_lookups=10, request_delay_seconds=0.0)
        enriched = enrich_earthquakes_with_weather(MagicMock(spec=requests.Session), usgs_payload, cfg)

        self.assertEqual(mock_weather.call_count, 1)
        self.assertEqual(enriched["ingestion_metadata"]["weather_api_calls"], 1)
        self.assertEqual(enriched["ingestion_metadata"]["weather_cache_hits"], 1)


class TestEndToEnd3NFAndStarSchema(unittest.TestCase):
    def test_3nf_idempotent_upsert_and_star_transform(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            db_path = tmp / "test_3nf.db"
            schema_path = Path("sql/create_tables.sql")

            weather_block = {
                "elevation": 100.0,
                "timezone": "Pacific/Honolulu",
                "timezone_abbreviation": "HST",
                "utc_offset_seconds": -36000,
                "current": {
                    "time": "2026-11-28T10:00",
                    "interval": 900,
                    "temperature_2m": 24.0,
                    "apparent_temperature": 25.0,
                    "relative_humidity_2m": 80,
                    "precipitation": 12.0,
                    "weather_code": 95,
                    "wind_speed_10m": 45.0,
                    "is_day": 1,
                },
            }

            payload_v1 = {
                "ingestion_metadata": {
                    "ingested_at_utc": "2026-11-28T10:05:00+00:00",
                    "usgs_feed": "all_day",
                    "usgs_feed_url": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson",
                    "usgs_metadata": {"generated": 1760000100000},
                },
                "events": [
                    {
                        "event_id": "us7000test1",
                        "usgs_feature": make_sample_feature(status="automatic", mag=4.8, updated_ms=1760000100000),
                        "open_meteo_weather": weather_block,
                    }
                ],
            }
            file_v1 = tmp / "v1.json"
            file_v1.write_text(json.dumps(payload_v1), encoding="utf-8")

            res1 = load_enriched_json_to_3nf(file_v1, db_path=db_path, schema_path=schema_path)
            self.assertEqual(res1["inserted"], 1)
            self.assertEqual(res1["weather_loaded"], 1)

            # Re-loading exact same file should skip due to matching SHA-256 hash
            res_dup = load_enriched_json_to_3nf(file_v1, db_path=db_path, schema_path=schema_path)
            self.assertEqual(res_dup["skipped"], 1)
            self.assertEqual(res_dup["earthquakes_total"], 1)

            # Revised USGS update (newer updated_ms, status='reviewed', mag=5.4) should update in-place
            payload_v2 = dict(payload_v1)
            payload_v2["events"] = [
                {
                    "event_id": "us7000test1",
                    "usgs_feature": make_sample_feature(status="reviewed", mag=5.4, updated_ms=1760000900000),
                    "open_meteo_weather": weather_block,
                }
            ]
            file_v2 = tmp / "v2.json"
            file_v2.write_text(json.dumps(payload_v2), encoding="utf-8")

            res_upd = load_enriched_json_to_3nf(file_v2, db_path=db_path, schema_path=schema_path)
            self.assertEqual(res_upd["updated"], 1)
            self.assertEqual(res_upd["earthquakes_total"], 1)

            # Run Star Schema transformation
            star_summary = transform_3nf_to_star_schema(db_path=db_path)
            self.assertEqual(star_summary["fact_rows"], 1)
            self.assertEqual(star_summary["dim_date_rows"], 1)

            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                row = conn.execute(
                    "SELECT magnitude, is_severe_weather, is_significant_quake, compound_risk_score "
                    "FROM fact_earthquake_weather_alerts WHERE event_id = 'us7000test1'"
                ).fetchone()
                self.assertEqual(row[0], 5.4)
                self.assertEqual(row[1], 1)
                self.assertEqual(row[2], 1)
                self.assertGreaterEqual(row[3], 70.0)

    def test_compound_risk_bounds(self) -> None:
        score_max, tier_max, _ = compute_compound_risk(
            magnitude=7.5,
            depth_km=10.0,
            tsunami_flag=1,
            severity_level=4,
            precipitation_mm=25.0,
            wind_speed_kmh=80.0,
        )
        self.assertEqual(score_max, 100.0)
        self.assertEqual(tier_max, "CRITICAL")

        score_high, tier_high, _ = compute_compound_risk(
            magnitude=4.0,
            depth_km=20.0,
            tsunami_flag=0,
            severity_level=2,
            precipitation_mm=5.0,
            wind_speed_kmh=20.0,
        )
        self.assertEqual(score_high, 56.0)
        self.assertEqual(tier_high, "HIGH")


if __name__ == "__main__":
    unittest.main()
