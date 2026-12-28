# Earthquake & Weather Alerts — End-to-End Geospatial Data Platform

**Track A:** Earthquake & Weather Alerts (USGS GeoJSON v1.0 + Open-Meteo Weather API)  
**Cloud Platform:** Databricks (Medallion Architecture: Bronze / Silver / Gold, Delta Lake, PySpark, Unity Catalog, Workflows)

---

## Project Overview

This repository implements an end-to-end geospatial data engineering platform spanning **Week 4 (API Ingestion & 3NF Modeling)** and **Week 5 (Star Schema & Databricks Medallion Pipeline)**:

1. **Ingest (`src/ingest.py`):** Pulls live seismic events from the approved [USGS Earthquake GeoJSON Feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/), enriches each epicenter with live weather from [Open-Meteo](https://open-meteo.com/), handles `429`/`5xx` rate limits with exponential backoff + jitter, caches nearby coordinates on a 2-decimal (~1.1 km) grid, and stores raw payloads in `landing_zone/`.
2. **Normalize (`sql/create_tables.sql`, `src/load_3nf.py`):** Loads raw JSON into a Third Normal Form (3NF) relational schema with foreign keys, check constraints, WMO weather code lookups, and idempotent deduplication (`event_id`, `updated_time_utc`, SHA-256 `record_hash`).
3. **Transform & Model (`sql/star_schema_tables.sql`, `src/transform_star_local.py`):** Converts normalized data into a Kimball-style **Star Schema** (`fact_earthquake_weather_alerts` + 5 conformed dimensions) featuring a **0–100 Compound Geospatial Risk Score** combining seismic magnitude, depth, tsunami status, and severe weather conditions.
4. **Databricks Medallion Pipeline (`src/databricks/`):** Implements `Bronze -> Silver -> Gold` in PySpark & Delta Lake with `MERGE INTO` deduplication, a quarantine table (`silver_quarantine_events`) for bad rows, Gold data-quality gates, and a serverless Databricks Workflow schedule (`databricks_job.json`).

---

## Repository Structure

```text
├── src/
│   ├── __init__.py
│   ├── ingest.py                        # Week 4: USGS + Open-Meteo API ingestion with retries & grid cache
│   ├── load_3nf.py                      # Week 4: Idempotent raw JSON -> 3NF SQLite loader + DQ checks
│   ├── transform_star_local.py          # Week 5: Local 3NF -> Gold Star Schema verifier
│   └── databricks/
│       ├── 01_bronze_ingest.py          # Bronze: Raw Delta append + Unity Catalog Volume archiving
│       ├── 02_silver_transform.py       # Silver: JSON parsing, DQ quarantine, Delta MERGE deduplication
│       ├── 03_gold_star_schema.py       # Gold: Star Schema Delta tables + regional hazard mart
│       └── databricks_job.json          # Databricks Workflows hourly serverless DAG definition
├── docs/
│   ├── architecture.md                  # End-to-end architecture, security & DQ gates
│   ├── 3nf_er_diagram.md                # Week 4: 3NF ER diagram & normalization rationale
│   ├── deduplication_strategy.md        # Week 4: Sliding-window & MERGE deduplication strategy
│   ├── star_schema_diagram.md           # Week 5: Gold Star Schema diagram & compound risk formula
│   └── databricks_setup_guide.md        # Step-by-step Databricks Free Edition signup & deployment guide
├── sql/
│   ├── create_tables.sql                # Week 4: 3NF DDL + WMO/Network/Status lookup seed data
│   ├── star_schema_tables.sql           # Week 5: Databricks Delta Lake Star Schema DDL
│   └── analytics_queries.sql            # Week 5: Dashboard & reporting SQL queries
├── landing_zone/
│   ├── sample_usgs_earthquakes.geojson  # Sample raw USGS GeoJSON snapshot
│   └── sample_earthquake_weather.json   # Sample enriched USGS + Open-Meteo payload
├── tests/
│   └── test_pipeline.py                 # Unit & integration tests (ingestion, retries, 3NF, Star Schema)
├── .env.example                         # Environment configuration template
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Quickstart (Local Execution)

### 1. Install Dependencies
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 2. Run API Ingestion (Week 4)
```bash
# Fetch past-day USGS earthquakes and enrich top 25 unique coordinate grids with Open-Meteo weather
python3 src/ingest.py --feed all_day --max-weather 25 --save-sample
```

### 3. Load 3NF Relational Database & Verify Idempotency (Week 4)
```bash
python3 src/load_3nf.py --input landing_zone/sample_earthquake_weather.json
```
Re-running `src/load_3nf.py` on the same file skips unchanged events via `record_hash` and `updated_time_utc`, ensuring zero duplicates.

### 4. Build & Verify Star Schema Locally (Week 5)
```bash
python3 src/transform_star_local.py
```

### 5. Run Automated Tests
```bash
python3 -m unittest discover -s tests -v
```

---

## Running on Databricks (No Credit Card Required)

Don't have a Databricks account yet? Follow the complete beginner walkthrough in [databricks_setup_guide.md](file:///Users/harguneet/Module5/docs/databricks_setup_guide.md) to:
1. Create a **Databricks Free Edition** serverless workspace.
2. Import the 3 Medallion notebooks from `src/databricks/`.
3. Run Bronze → Silver → Gold on Serverless compute.
4. Build an AI/BI Dashboard using [analytics_queries.sql](file:///Users/harguneet/Module5/sql/analytics_queries.sql).
5. Schedule automated hourly runs with Databricks Workflows.

---

## Suggested 3–5 Minute Demo Video Walkthrough

1. **Architecture & Data Sources (0:45):** Show [architecture.md](file:///Users/harguneet/Module5/docs/architecture.md) and explain USGS GeoJSON + Open-Meteo geospatial enrichment.
2. **Ingestion & Resilience (1:00):** Run `python3 src/ingest.py --feed all_day --max-weather 15`, highlighting coordinate grid caching and retry/backoff logic.
3. **3NF & Deduplication (1:00):** Show [3nf_er_diagram.md](file:///Users/harguneet/Module5/docs/3nf_er_diagram.md), run `src/load_3nf.py` twice to demonstrate idempotent upsert skipping duplicates.
4. **Databricks Medallion & Star Schema (1:30):** Walk through `01_bronze_ingest` → `02_silver_transform` (quarantine + `MERGE INTO`) → `03_gold_star_schema` in Databricks Unity Catalog.
5. **Analytics & Automation (0:45):** Show the Databricks SQL Dashboard map/KPIs and the hourly Workflow schedule.

