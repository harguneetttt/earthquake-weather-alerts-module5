# End-to-End Platform Architecture

## Medallion Data Platform Overview

```mermaid
flowchart LR
    subgraph Sources["External Public APIs"]
        USGS["USGS Earthquake API<br/>(GeoJSON v1.0 Feeds)"]
        OM["Open-Meteo API<br/>(/v1/forecast Current Weather)"]
    end

    subgraph Ingestion["Week 4: Python Ingestion & 3NF"]
        ING["src/ingest.py<br/>Retry / Exponential Backoff<br/>2-Decimal Grid Cache"]
        LZ["landing_zone/<br/>Raw GeoJSON & Enriched JSON"]
        L3NF["src/load_3nf.py<br/>Idempotent Upsert + DQ"]
        SQL3NF[("3NF Relational DB<br/>sql/create_tables.sql")]
    end

    subgraph Databricks["Week 5: Databricks Medallion (Delta Lake + PySpark)"]
        BR["01_bronze_ingest<br/>bronze_earthquake_weather_raw<br/>(Append-only Raw Audit)"]
        SV["02_silver_transform<br/>silver_earthquake_weather<br/>(Delta MERGE + Quarantine)"]
        GD["03_gold_star_schema<br/>5 Dimensions + Fact Table<br/>gold_regional_hazard_summary"]
    end

    subgraph Serving["Analytics & Orchestration"]
        DASH["Databricks AI/BI Dashboard<br/>sql/analytics_queries.sql"]
        JOB["Databricks Workflows<br/>Hourly Serverless Job"]
    end

    USGS --> ING
    OM --> ING
    ING --> LZ
    LZ --> L3NF
    L3NF --> SQL3NF

    USGS --> BR
    OM --> BR
    LZ --> BR
    BR --> SV
    SV --> GD
    GD --> DASH
    JOB -.-> BR
    JOB -.-> SV
    JOB -.-> GD
```

## Credential & Configuration Security Best Practices

1. **Zero Hardcoded Secrets:** All runtime configuration is driven via `.env` locally (ignored in `.gitignore`) and Databricks **Widgets / Secret Scopes** in the cloud.
2. **Template Only in Git:** `.env.example` documents expected environment keys without real tokens.
3. **Keyless Public APIs + Optional Webhook Scoping:** Both USGS (`earthquake.usgs.gov`) and Open-Meteo (`api.open-meteo.com`) are public APIs requiring no API keys. For optional downstream alerting webhooks or CI/CD Databricks PATs, store secrets via `dbutils.secrets.get(scope="eq-weather", key="...")` or GitHub Actions Encrypted Secrets.
4. **Least-Privilege Unity Catalog Governance:** All tables and landing volumes live inside a dedicated Unity Catalog schema (`workspace.earthquake_weather`).

## Data Quality Gates Across Layers

| Layer | Validation & Quality Controls | Failure Action |
| :--- | :--- | :--- |
| **Ingestion** | GeoJSON `FeatureCollection` schema check; lat/lon range `[-90,90]` / `[-180,180]`; HTTP `429`/`5xx` exponential backoff + `Retry-After`. | Log warning, retry with jitter, skip malformed coordinates cleanly. |
| **3NF Loader** | `PRAGMA foreign_keys = ON`; `CHECK` constraints (`humidity 0-100`, `precip >= 0`, `wind >= 0`, `severity 0-4`); post-load FK & duplicate checks. | Rollback transaction or raise error on integrity violation. |
| **Silver (Delta)** | Non-null `event_id` & `event_time_utc`; coordinate bounds check; `ROW_NUMBER()` + `MERGE INTO` deduplication. | Route invalid rows to `silver_quarantine_events` (zero silent drops). |
| **Gold (Delta)** | Silver-to-Gold row count parity check; zero null foreign keys in `fact_earthquake_weather_alerts`. | Fail Databricks job task before dashboard refresh if invariants fail. |

