# Deduplication & Idempotency Strategy

USGS GeoJSON summary feeds (`all_hour`, `all_day`, `all_week`, etc.) are **rolling sliding-window snapshots**. Polling `all_day.geojson` every hour means ~95% of events returned in run $N+1$ were already seen in run $N$, and some existing events will arrive with **revised metadata** (for example, `status` upgrading from `automatic` to `reviewed`, or a revised `mag` / `felt` count).

Our platform enforces deterministic deduplication across every layer:

---

## 1. Upstream Event Lifecycle & Keys

| Field | Role in Deduplication |
| :--- | :--- |
| `event_id` (USGS `feature.id`) | Immutable natural primary key assigned by USGS (e.g., `us7000abcd`). |
| `updated_time_utc` (`properties.updated`) | Monotonic revision timestamp set by USGS whenever an earthquake's parameters change. |
| `record_hash` (`SHA-256` of sorted `usgs_feature` JSON) | Detects whether any attribute actually changed between polls, avoiding unnecessary writes. |

---

## 2. Layer-by-Layer Deduplication Rules

### Layer A — API Ingestion (`src/ingest.py`)
- **Open-Meteo Coordinate Grid Caching:** Multiple aftershocks occurring near the same epicenter share nearly identical coordinates. Rounding `(latitude, longitude)` to 2 decimal places (~1.1 km grid) caches the Open-Meteo response within a single run, cutting redundant API calls by 30–60% and preventing HTTP `429` rate limits.
- **Immutable Landing Snapshots:** Each poll writes a timestamped file to `landing_zone/` so raw history is never overwritten (append-only audit trail).

### Layer B — 3NF Relational Database (`src/load_3nf.py`)
1. **Location Deduplication:** `locations.coord_key` (`"{lat:.4f},{lon:.4f}"`) uses `ON CONFLICT(coord_key) DO UPDATE` with `COALESCE(...)` to enrich timezone/elevation without duplicating coordinate rows.
2. **Earthquake Upsert Rule:** Before updating `earthquakes` on `event_id` conflict:
   - If `existing.record_hash == incoming.record_hash` → **SKIP** (exact duplicate poll).
   - If `incoming.updated_time_utc < existing.updated_time_utc` → **SKIP** (out-of-order / stale replay protection).
   - Otherwise (`incoming.updated_time_utc >= existing.updated_time_utc` and payload changed) → **UPDATE** the existing `event_id` row in place.
3. **Weather Observation Deduplication:** `weather_observations` enforces a composite unique constraint `UNIQUE(event_id, observed_time_utc)` with `INSERT OR IGNORE`, preventing duplicate weather snapshots when the same Open-Meteo 15-minute observation interval is re-polled.

### Layer C — Databricks Medallion Pipeline (`src/databricks/02_silver_transform.py`)
- **Bronze (`bronze_earthquake_weather_raw`):** Append-only Delta table storing every raw payload with `_ingested_at` and `_batch_id` for full replayability.
- **Silver (`silver_earthquakes`):**
  1. Within each micro-batch, rank records partitioned by `event_id` using `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY updated_time_utc DESC, _ingested_at DESC) = 1`.
  2. Apply **Delta Lake `MERGE INTO`** against `silver_earthquakes`:
     - `WHEN MATCHED AND source.updated_time_utc > target.updated_time_utc OR (source.updated_time_utc = target.updated_time_utc AND source.record_hash <> target.record_hash)` → `UPDATE SET *`
     - `WHEN NOT MATCHED` → `INSERT *`
- **Gold (`fact_earthquake_weather_alerts`):** Rebuilt/merged deterministically by `event_id` from deduplicated Silver tables, guaranteeing exactly **one fact row per unique earthquake event**.

