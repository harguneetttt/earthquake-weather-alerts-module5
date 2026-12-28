# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Layer: Star Schema Modeling & Regional Hazard Mart
# MAGIC
# MAGIC **Medallion Layer:** Gold
# MAGIC - Builds conformed dimension tables (`dim_date`, `dim_location`, `dim_seismic_network`, `dim_weather_condition`, `dim_alert_tier`)
# MAGIC - Builds central `fact_earthquake_weather_alerts` partitioned by `date_key`
# MAGIC - Builds `gold_regional_hazard_summary` for BI Dashboards & Databricks SQL Genie
# MAGIC - Enforces Gold referential integrity & uniqueness assertions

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

catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
spark.sql(f"USE `{catalog_name}`.`{schema_name}`")

# COMMAND ----------

from pyspark.sql import functions as F

silver_df = spark.table("silver_earthquake_weather")

# WMO Weather Code lookup DataFrame
wmo_lookup_rows = [
    (0, "Clear", "Clear sky", 0),
    (1, "Clear", "Mainly clear", 0),
    (2, "Cloudy", "Partly cloudy", 0),
    (3, "Cloudy", "Overcast", 1),
    (45, "Fog", "Fog", 1),
    (48, "Fog", "Depositing rime fog", 2),
    (51, "Drizzle", "Light drizzle", 1),
    (53, "Drizzle", "Moderate drizzle", 1),
    (55, "Drizzle", "Dense drizzle", 2),
    (56, "Freezing Rain", "Light freezing drizzle", 2),
    (57, "Freezing Rain", "Dense freezing drizzle", 3),
    (61, "Rain", "Slight rain", 1),
    (63, "Rain", "Moderate rain", 2),
    (65, "Rain", "Heavy rain", 3),
    (66, "Freezing Rain", "Light freezing rain", 3),
    (67, "Freezing Rain", "Heavy freezing rain", 4),
    (71, "Snow", "Slight snow fall", 2),
    (73, "Snow", "Moderate snow fall", 2),
    (75, "Snow", "Heavy snow fall", 3),
    (77, "Snow", "Snow grains", 2),
    (80, "Showers", "Slight rain showers", 1),
    (81, "Showers", "Moderate rain showers", 2),
    (82, "Showers", "Violent rain showers", 4),
    (85, "Snow Showers", "Slight snow showers", 2),
    (86, "Snow Showers", "Heavy snow showers", 3),
    (95, "Thunderstorm", "Thunderstorm (slight or moderate)", 3),
    (96, "Thunderstorm", "Thunderstorm with slight hail", 4),
    (99, "Thunderstorm", "Thunderstorm with heavy hail", 4),
]
wmo_df = spark.createDataFrame(
    wmo_lookup_rows,
    ["wmo_code", "condition_category", "condition_description", "severity_level"],
)

enriched = (
    silver_df.join(wmo_df, on="wmo_code", how="left")
    .withColumn(
        "condition_category",
        F.when(F.col("wmo_code").isNull(), F.lit("Unavailable"))
        .otherwise(F.coalesce(F.col("condition_category"), F.lit("Other"))),
    )
    .withColumn(
        "condition_description",
        F.when(F.col("wmo_code").isNull(), F.lit("Weather lookup not available"))
        .otherwise(F.coalesce(F.col("condition_description"), F.concat(F.lit("WMO code "), F.col("wmo_code").cast("string")))),
    )
    .withColumn(
        "severity_level",
        F.when(F.col("wmo_code").isNull(), F.lit(0))
        .otherwise(F.coalesce(F.col("severity_level"), F.lit(1))),
    )
    .withColumn(
        "depth_zone",
        F.when(F.col("depth_km").isNull(), F.lit("Unknown"))
        .when(F.col("depth_km") < 70.0, F.lit("Shallow (<70 km)"))
        .when(F.col("depth_km") <= 300.0, F.lit("Intermediate (70-300 km)"))
        .otherwise(F.lit("Deep (>300 km)")),
    )
    .withColumn(
        "magnitude_band",
        F.when(F.col("magnitude").isNull() | (F.col("magnitude") < 2.0), F.lit("Micro (<2.0)"))
        .when(F.col("magnitude") < 4.0, F.lit("Minor (2.0-3.9)"))
        .when(F.col("magnitude") < 5.0, F.lit("Light (4.0-4.9)"))
        .when(F.col("magnitude") < 6.0, F.lit("Moderate (5.0-5.9)"))
        .otherwise(F.lit("Strong+ (6.0+)")),
    )
    .withColumn(
        "_seismic_score",
        F.least(
            F.lit(70.0),
            F.least(F.lit(55.0), F.greatest(F.lit(0.0), F.coalesce(F.col("magnitude"), F.lit(0.0))) * 8.0)
            + F.when(F.col("depth_km") < 30.0, F.lit(10.0)).when(F.col("depth_km") < 70.0, F.lit(5.0)).otherwise(F.lit(0.0))
            + F.when(F.col("tsunami_flag") == 1, F.lit(15.0)).otherwise(F.lit(0.0)),
        ),
    )
    .withColumn(
        "_weather_score",
        F.least(
            F.lit(30.0),
            (F.col("severity_level") * 4.5)
            + F.least(F.lit(6.0), F.greatest(F.lit(0.0), F.coalesce(F.col("precipitation_mm"), F.lit(0.0))) * 0.6)
            + F.least(F.lit(6.0), F.greatest(F.lit(0.0), F.coalesce(F.col("wind_speed_kmh"), F.lit(0.0))) * 0.1),
        ),
    )
    .withColumn("compound_risk_score", F.round(F.least(F.lit(100.0), F.col("_seismic_score") + F.col("_weather_score")), 2))
    .withColumn(
        "compound_risk_tier",
        F.when(F.col("compound_risk_score") >= 70.0, F.lit("CRITICAL"))
        .when(F.col("compound_risk_score") >= 45.0, F.lit("HIGH"))
        .when(F.col("compound_risk_score") >= 25.0, F.lit("MODERATE"))
        .otherwise(F.lit("LOW")),
    )
    .withColumn(
        "recommended_action",
        F.when(F.col("compound_risk_tier") == "CRITICAL", F.lit("Issue immediate multi-hazard emergency & tsunami/landslide dispatch"))
        .when(F.col("compound_risk_tier") == "HIGH", F.lit("Escalate to regional response desk and monitor severe weather impact"))
        .when(F.col("compound_risk_tier") == "MODERATE", F.lit("Log advisory alert and track aftershock & weather updates"))
        .otherwise(F.lit("Routine automated telemetry monitoring")),
    )
    .withColumn("date_key", F.date_format(F.col("event_time_utc"), "yyyyMMdd").cast("int"))
    .withColumn("location_key", F.substring(F.sha2(F.concat_ws("|", F.col("coord_key"), F.col("depth_zone")), 256), 1, 16))
    .withColumn("network_key", F.substring(F.sha2(F.concat_ws("|", F.col("network_code"), F.col("status_code"), F.col("mag_type")), 256), 1, 16))
    .withColumn(
        "weather_condition_key",
        F.when(F.col("wmo_code").isNull(), F.lit("UNKNOWN"))
        .otherwise(F.concat_ws("_", F.col("wmo_code").cast("string"), F.coalesce(F.col("is_day").cast("string"), F.lit("U")))),
    )
    .withColumn("alert_tier_key", F.concat_ws("|", F.col("alert_level"), F.col("magnitude_band"), F.col("compound_risk_tier")))
)

# 1. Build Dimensions
dim_date = (
    enriched.select("date_key", F.to_date("event_time_utc").alias("full_date"))
    .dropDuplicates(["date_key"])
    .withColumn("year", F.year("full_date"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
    .withColumn("day_of_month", F.dayofmonth("full_date"))
    .withColumn("day_of_week", F.dayofweek("full_date"))
    .withColumn("day_name", F.date_format("full_date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))
)

dim_location = (
    enriched.select(
        "location_key",
        "coord_key",
        "place_name",
        F.col("region_parsed").alias("region"),
        "country_or_state",
        "latitude",
        "longitude",
        F.when(F.col("latitude") >= 0, F.lit("N")).otherwise(F.lit("S")).alias("hemisphere_ns"),
        F.when(F.col("longitude") >= 0, F.lit("E")).otherwise(F.lit("W")).alias("hemisphere_ew"),
        "depth_zone",
        "elevation_m",
        "timezone",
    )
    .dropDuplicates(["location_key"])
)

dim_seismic_network = (
    enriched.select(
        "network_key",
        "network_code",
        F.concat(F.lit("Seismic Network ("), F.upper(F.col("network_code")), F.lit(")")).alias("network_name"),
        F.col("status_code").alias("event_status"),
        "mag_type",
    )
    .dropDuplicates(["network_key"])
)

dim_weather_condition = (
    enriched.select(
        "weather_condition_key",
        "wmo_code",
        "condition_category",
        "condition_description",
        "severity_level",
        "is_day",
    )
    .dropDuplicates(["weather_condition_key"])
)

dim_alert_tier = (
    enriched.select(
        "alert_tier_key",
        F.col("alert_level").alias("usgs_alert_level"),
        "magnitude_band",
        "compound_risk_tier",
        "recommended_action",
    )
    .dropDuplicates(["alert_tier_key"])
)

# 2. Build Fact Table
fact_alerts = (
    enriched.select(
        "event_id",
        "date_key",
        "location_key",
        "network_key",
        "weather_condition_key",
        "alert_tier_key",
        "event_time_utc",
        "magnitude",
        "depth_km",
        "significance",
        "felt_reports",
        "tsunami_flag",
        "temperature_c",
        "apparent_temperature_c",
        "relative_humidity_pct",
        "precipitation_mm",
        "wind_speed_kmh",
        "compound_risk_score",
        F.when(
            (F.col("severity_level") >= 3)
            | (F.coalesce(F.col("precipitation_mm"), F.lit(0.0)) >= 5.0)
            | (F.coalesce(F.col("wind_speed_kmh"), F.lit(0.0)) >= 40.0),
            F.lit(1),
        )
        .otherwise(F.lit(0))
        .alias("is_severe_weather"),
        F.when(
            (F.coalesce(F.col("magnitude"), F.lit(0.0)) >= 4.5)
            | (F.col("tsunami_flag") == 1)
            | (F.coalesce(F.col("significance"), F.lit(0)) >= 600),
            F.lit(1),
        )
        .otherwise(F.lit(0))
        .alias("is_significant_quake"),
    )
    .dropDuplicates(["event_id"])
)

# 3. Write Gold Star Schema Delta Tables
dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_date")
dim_location.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_location")
dim_seismic_network.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_seismic_network")
dim_weather_condition.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_weather_condition")
dim_alert_tier.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_alert_tier")

(
    fact_alerts.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("date_key")
    .saveAsTable("fact_earthquake_weather_alerts")
)

# 4. Pre-aggregated Regional Mart for BI Dashboards (SQL avoids Spark Connect self-lineage alias ambiguity)
spark.sql(
    """
    CREATE OR REPLACE TABLE gold_regional_hazard_summary AS
    SELECT
        COALESCE(l.country_or_state, l.region, 'Global / Offshore') AS region_group,
        COUNT(*)                                                    AS event_count,
        ROUND(AVG(f.magnitude), 2)                                  AS avg_magnitude,
        ROUND(MAX(f.magnitude), 2)                                  AS max_magnitude,
        ROUND(AVG(f.depth_km), 1)                                   AS avg_depth_km,
        ROUND(AVG(f.temperature_c), 1)                              AS avg_temp_c,
        SUM(f.is_severe_weather)                                    AS severe_weather_events,
        ROUND(MAX(f.compound_risk_score), 2)                        AS peak_risk_score
    FROM fact_earthquake_weather_alerts f
    INNER JOIN dim_location l
        ON f.location_key = l.location_key
    GROUP BY COALESCE(l.country_or_state, l.region, 'Global / Offshore')
    """
)

# 5. Gold Data Quality Gate
fact_cnt = spark.table("fact_earthquake_weather_alerts").count()
silver_cnt = silver_df.count()
assert fact_cnt == silver_cnt, f"Row count mismatch between Silver ({silver_cnt}) and Gold Fact ({fact_cnt})"
assert fact_alerts.filter(F.col("location_key").isNull() | F.col("alert_tier_key").isNull()).count() == 0, "Null FK detected in Gold Fact"

print(f"Gold Star Schema built successfully! fact_earthquake_weather_alerts={fact_cnt} rows.")
display(spark.table("gold_regional_hazard_summary").orderBy(F.col("peak_risk_score").desc()).limit(15))

