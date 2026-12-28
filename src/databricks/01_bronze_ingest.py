# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Layer: Raw Ingestion (USGS Earthquakes + Open-Meteo Weather)
# MAGIC
# MAGIC **Medallion Layer:** Bronze (Append-only raw Delta Lake storage)
# MAGIC **Supports two modes via Databricks Widget `ingest_mode`:**
# MAGIC - `live_api`: Fetches USGS GeoJSON + Open-Meteo directly with exponential backoff & coordinate caching, and optionally archives raw JSON to a Unity Catalog Volume.
# MAGIC - `landing_volume`: Reads pre-uploaded enriched JSON files from `/Volumes/<catalog>/<schema>/landing_zone`.

# COMMAND ----------

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Any, Protocol
    from pyspark.sql import SparkSession

    class _DBUtilsWidgets(Protocol):
        def text(self, name: str, defaultValue: str, label: str = ...) -> None: ...
        def dropdown(self, name: str, defaultValue: str, choices: list[str], label: str = ...) -> None: ...
        def get(self, name: str) -> str: ...

    class _DBUtils(Protocol):
        widgets: _DBUtilsWidgets

    dbutils: _DBUtils
    spark: SparkSession

    def display(input: Any = ..., *args: Any, **kwargs: Any) -> None: ...

dbutils.widgets.text("catalog_name", "workspace", "Unity Catalog Name")
dbutils.widgets.text("schema_name", "earthquake_weather", "Target Schema Name")
dbutils.widgets.dropdown("ingest_mode", "live_api", ["live_api", "landing_volume"], "Ingestion Mode")
dbutils.widgets.dropdown(
    "usgs_feed",
    "all_day",
    ["all_hour", "all_day", "2.5_day", "4.5_day", "significant_day", "all_week"],
    "USGS Feed",
)
dbutils.widgets.text("max_weather_lookups", "50", "Max Open-Meteo Lookups")

catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
ingest_mode = dbutils.widgets.get("ingest_mode").strip()
usgs_feed = dbutils.widgets.get("usgs_feed").strip()
max_weather_lookups = int(dbutils.widgets.get("max_weather_lookups"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{schema_name}`")
spark.sql(f"USE `{catalog_name}`.`{schema_name}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog_name}`.`{schema_name}`.landing_zone")

landing_volume_path = f"/Volumes/{catalog_name}/{schema_name}/landing_zone"
print(f"Using {catalog_name}.{schema_name} | Mode={ingest_mode} | Volume={landing_volume_path}")

# COMMAND ----------

import hashlib
import json
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

OPEN_METEO_VARS = (
    "temperature_2m,relative_humidity_2m,apparent_temperature,"
    "is_day,precipitation,weather_code,wind_speed_10m"
)


def fetch_with_backoff(session: requests.Session, url: str, params: dict | None = None, max_retries: int = 4) -> dict:
    """HTTP GET with Retry-After and exponential backoff + jitter."""
    for attempt in range(max_retries + 1):
        resp = session.get(url, params=params, timeout=15)
        if resp.status_code in (429, 500, 502, 503, 504):
            if attempt == max_retries:
                resp.raise_for_status()
            retry_after = resp.headers.get("Retry-After")
            wait_s = float(retry_after) if retry_after and retry_after.isdigit() else (1.5 * (2**attempt) + random.uniform(0, 0.5))
            time.sleep(min(wait_s, 30.0))
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError(f"Failed request to {url}")


def ingest_from_live_apis(feed_name: str, max_lookups: int) -> tuple[list[dict], str]:
    """Fetch USGS GeoJSON and enrich valid coordinates with Open-Meteo weather."""
    usgs_url = f"https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{feed_name}.geojson"
    with requests.Session() as session:
        session.headers.update({"User-Agent": "Databricks-EarthquakeWeatherPipeline/1.0"})
        usgs_payload = fetch_with_backoff(session, usgs_url)

        features = sorted(
            usgs_payload.get("features", []),
            key=lambda f: float((f.get("properties") or {}).get("mag") or -999.0),
            reverse=True,
        )
        weather_cache = {}
        api_calls = 0
        events = []

        for feat in features:
            coords = (feat.get("geometry") or {}).get("coordinates") or []
            weather_payload = None
            weather_status = "skipped_invalid_coords"

            if len(coords) >= 2 and coords[0] is not None and coords[1] is not None:
                lon, lat = float(coords[0]), float(coords[1])
                if -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0:
                    grid_key = (round(lat, 2), round(lon, 2))
                    if grid_key in weather_cache:
                        weather_payload = weather_cache[grid_key]
                        weather_status = "ok_cached"
                    elif api_calls < max_lookups:
                        try:
                            weather_payload = fetch_with_backoff(
                                session,
                                "https://api.open-meteo.com/v1/forecast",
                                params={
                                    "latitude": grid_key[0],
                                    "longitude": grid_key[1],
                                    "current": OPEN_METEO_VARS,
                                    "timezone": "auto",
                                },
                            )
                            weather_cache[grid_key] = weather_payload
                            api_calls += 1
                            weather_status = "ok_live"
                            time.sleep(0.1)
                        except Exception as exc:
                            weather_status = f"error:{exc}"
                    else:
                        weather_status = "skipped_lookup_cap"

            raw_bytes = json.dumps(feat, sort_keys=True).encode("utf-8")
            events.append(
                {
                    "event_id": feat.get("id"),
                    "usgs_feature": feat,
                    "usgs_record_sha256": hashlib.sha256(raw_bytes).hexdigest(),
                    "weather_lookup_status": weather_status,
                    "open_meteo_weather": weather_payload,
                }
            )

    ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    archive_file = Path(landing_volume_path) / f"enriched_earthquake_weather_{feed_name}_{ts_slug}.json"
    envelope = {
        "ingestion_metadata": {
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
            "usgs_feed": feed_name,
            "usgs_feed_url": usgs_url,
            "usgs_metadata": usgs_payload.get("metadata", {}),
            "weather_api_calls": api_calls,
        },
        "events": events,
    }
    archive_file.write_text(json.dumps(envelope, indent=2), encoding="utf-8")
    return events, str(archive_file)


def load_from_landing_volume(volume_dir: str) -> tuple[list[dict], str]:
    """Load the latest JSON file uploaded to the Unity Catalog landing_zone Volume."""
    files = sorted(Path(volume_dir).glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not files:
        raise FileNotFoundError(
            f"No JSON files found in {volume_dir}. Upload sample_earthquake_weather.json or switch ingest_mode to live_api."
        )
    latest = files[0]
    payload = json.loads(latest.read_text(encoding="utf-8"))
    return payload.get("events", []), str(latest)


if ingest_mode == "live_api":
    raw_events, source_file = ingest_from_live_apis(usgs_feed, max_weather_lookups)
else:
    raw_events, source_file = load_from_landing_volume(landing_volume_path)

batch_id = str(uuid.uuid4())
ingested_ts = datetime.now(timezone.utc)

bronze_rows = [
    (
        ev.get("event_id"),
        json.dumps(ev.get("usgs_feature")),
        json.dumps(ev.get("open_meteo_weather")) if ev.get("open_meteo_weather") else None,
        ev.get("usgs_record_sha256"),
        ev.get("weather_lookup_status"),
        usgs_feed,
        source_file,
        batch_id,
        ingested_ts,
    )
    for ev in raw_events
]

bronze_schema = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("usgs_feature_json", StringType(), False),
        StructField("open_meteo_weather_json", StringType(), True),
        StructField("record_hash", StringType(), False),
        StructField("weather_lookup_status", StringType(), True),
        StructField("feed_name", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingested_at_utc", TimestampType(), False),
    ]
)

bronze_df = spark.createDataFrame(bronze_rows, schema=bronze_schema)
(
    bronze_df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("bronze_earthquake_weather_raw")
)

print(f"Bronze append complete: {bronze_df.count()} raw rows written from {source_file} (batch={batch_id}).")
display(spark.table("bronze_earthquake_weather_raw").orderBy(F.col("ingested_at_utc").desc()).limit(10))

