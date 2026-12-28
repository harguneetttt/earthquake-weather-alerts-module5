# Analytical Star Schema (Gold Layer)

The Gold analytical layer transforms the normalized 3NF/Silver entities into a **Kimball-style Star Schema** optimized for BI dashboards, geospatial heatmaps, and Databricks SQL queries.

## Star Schema Diagram

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "date_key"
    DIM_LOCATION ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "location_key"
    DIM_SEISMIC_NETWORK ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "network_key"
    DIM_WEATHER_CONDITION ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "weather_condition_key"
    DIM_ALERT_TIER ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "alert_tier_key"

    FACT_EARTHQUAKE_WEATHER_ALERTS {
        STRING event_id PK
        INT date_key FK
        STRING location_key FK
        STRING network_key FK
        STRING weather_condition_key FK
        STRING alert_tier_key FK
        TIMESTAMP event_time_utc
        DOUBLE magnitude
        DOUBLE depth_km
        INT significance
        INT felt_reports
        INT tsunami_flag
        DOUBLE temperature_c
        DOUBLE apparent_temperature_c
        DOUBLE relative_humidity_pct
        DOUBLE precipitation_mm
        DOUBLE wind_speed_kmh
        DOUBLE compound_risk_score
        INT is_severe_weather
        INT is_significant_quake
    }

    DIM_DATE {
        INT date_key PK
        DATE full_date
        INT year
        INT quarter
        INT month
        STRING month_name
        INT day_of_month
        INT day_of_week
        STRING day_name
        BOOLEAN is_weekend
    }

    DIM_LOCATION {
        STRING location_key PK
        STRING coord_key
        STRING place_name
        STRING region
        STRING country_or_state
        DOUBLE latitude
        DOUBLE longitude
        STRING hemisphere_ns
        STRING hemisphere_ew
        STRING depth_zone
        DOUBLE elevation_m
        STRING timezone
    }

    DIM_SEISMIC_NETWORK {
        STRING network_key PK
        STRING network_code
        STRING network_name
        STRING event_status
        STRING mag_type
    }

    DIM_WEATHER_CONDITION {
        STRING weather_condition_key PK
        INT wmo_code
        STRING condition_category
        STRING condition_description
        INT severity_level
        INT is_day
    }

    DIM_ALERT_TIER {
        STRING alert_tier_key PK
        STRING usgs_alert_level
        STRING magnitude_band
        STRING compound_risk_tier
        STRING recommended_action
    }
```

## Fact Grain & Key Design Decisions

- **Fact Grain:** Exactly **1 row per unique earthquake `event_id`**, enriched with the co-located Open-Meteo weather snapshot at the epicenter.
- **Compound Risk Score (`0–100`):** Combines seismic hazard and local weather severity so emergency response teams can prioritize high-magnitude shallow earthquakes coinciding with storms or heavy precipitation (e.g., heightened landslide or response-delay risk):
  - **Seismic Component (max 70 pts):** $\min(55, \max(0, \text{magnitude}) \times 8) + \text{shallow depth bonus} (10 \text{ if } <30\text{ km}, 5 \text{ if } <70\text{ km}) + \text{tsunami bonus} (15 \text{ if } \text{tsunami\_flag}=1)$
  - **Weather Component (max 30 pts):** $(\text{severity\_level} \times 4.5) + \min(6, \text{precipitation\_mm} \times 0.6) + \min(6, \text{wind\_speed\_kmh} \times 0.1)$
- **Partitioning:** `fact_earthquake_weather_alerts` is partitioned by `date_key` (`YYYYMMDD`) in Delta Lake for efficient time-window pruning in Databricks SQL.

