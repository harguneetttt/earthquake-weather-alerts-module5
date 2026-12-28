-- =============================================================================
-- Gold Layer Analytical Queries (Databricks SQL / AI/BI Dashboard)
-- =============================================================================

-- 1. Executive KPI Summary
SELECT
    COUNT(*)                                        AS total_earthquakes,
    ROUND(AVG(magnitude), 2)                        AS avg_magnitude,
    ROUND(MAX(magnitude), 2)                        AS max_magnitude,
    SUM(tsunami_flag)                               AS tsunami_alerts,
    SUM(is_significant_quake)                       AS significant_earthquakes,
    SUM(is_severe_weather)                          AS severe_weather_co_occurrences,
    ROUND(AVG(compound_risk_score), 2)              AS avg_compound_risk_score
FROM fact_earthquake_weather_alerts;

-- 2. Top 10 Highest Compound-Risk Events (Earthquake + Weather Hazard)
SELECT
    f.event_id,
    f.event_time_utc,
    l.place_name,
    l.country_or_state,
    l.latitude,
    l.longitude,
    f.magnitude,
    f.depth_km,
    w.condition_description AS weather_condition,
    f.temperature_c,
    f.precipitation_mm,
    f.wind_speed_kmh,
    a.compound_risk_tier,
    f.compound_risk_score,
    a.recommended_action
FROM fact_earthquake_weather_alerts f
JOIN dim_location l          ON f.location_key = l.location_key
JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
JOIN dim_alert_tier a        ON f.alert_tier_key = a.alert_tier_key
ORDER BY f.compound_risk_score DESC, f.magnitude DESC
LIMIT 10;

-- 3. Seismic Activity & Weather Risk Breakdown by Region / Country
SELECT
    COALESCE(l.country_or_state, l.region, 'Offshore / Global') AS region_group,
    COUNT(*)                                                    AS event_count,
    ROUND(AVG(f.magnitude), 2)                                  AS avg_magnitude,
    ROUND(MAX(f.magnitude), 2)                                  AS max_magnitude,
    ROUND(AVG(f.depth_km), 1)                                   AS avg_depth_km,
    ROUND(AVG(f.temperature_c), 1)                              AS avg_temp_c,
    SUM(f.is_severe_weather)                                    AS severe_weather_events,
    ROUND(MAX(f.compound_risk_score), 2)                        AS peak_risk_score
FROM fact_earthquake_weather_alerts f
JOIN dim_location l ON f.location_key = l.location_key
GROUP BY COALESCE(l.country_or_state, l.region, 'Offshore / Global')
ORDER BY event_count DESC, peak_risk_score DESC;

-- 4. Distribution by Magnitude Band and Weather Condition Category
SELECT
    a.magnitude_band,
    w.condition_category,
    COUNT(*)                            AS event_count,
    ROUND(AVG(f.compound_risk_score),2) AS avg_risk_score
FROM fact_earthquake_weather_alerts f
JOIN dim_alert_tier a        ON f.alert_tier_key = a.alert_tier_key
JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
GROUP BY a.magnitude_band, w.condition_category
ORDER BY avg_risk_score DESC, event_count DESC;

-- 5. Daily Trend of Seismic Events and Average Compound Risk
SELECT
    d.full_date,
    d.day_name,
    COUNT(*)                            AS event_count,
    ROUND(AVG(f.magnitude), 2)          AS avg_magnitude,
    MAX(f.magnitude)                    AS max_magnitude,
    ROUND(AVG(f.compound_risk_score),2) AS avg_risk_score
FROM fact_earthquake_weather_alerts f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.full_date, d.day_name
ORDER BY d.full_date DESC;

