# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Layer: Cleansing, Data Quality Quarantine & Delta MERGE Deduplication
# MAGIC
# MAGIC **Medallion Layer:** Silver
# MAGIC - Parses nested JSON (`usgs_feature_json`, `open_meteo_weather_json`) with strict PySpark schemas.
# MAGIC - Routes malformed or out-of-range records to `silver_quarantine_events` (zero silent data loss).
# MAGIC - Applies Delta Lake `MERGE INTO` on `event_id` using `updated_time_utc` and `record_hash` so revised USGS events update cleanly without duplicates.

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

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

usgs_feature_schema = StructType(
    [
        StructField("id", StringType(), True),
        StructField(
            "properties",
            StructType(
                [
                    StructField("mag", DoubleType(), True),
                    StructField("place", StringType(), True),
                    StructField("time", LongType(), True),
                    StructField("updated", LongType(), True),
                    StructField("tsunami", IntegerType(), True),
                    StructField("sig", IntegerType(), True),
                    StructField("net", StringType(), True),
                    StructField("status", StringType(), True),
                    StructField("magType", StringType(), True),
                    StructField("alert", StringType(), True),
                    StructField("felt", IntegerType(), True),
                    StructField("cdi", DoubleType(), True),
                    StructField("mmi", DoubleType(), True),
                    StructField("type", StringType(), True),
                    StructField("url", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "geometry",
            StructType([StructField("coordinates", ArrayType(DoubleType()), True)]),
            True,
        ),
    ]
)

weather_schema = StructType(
    [
        StructField("elevation", DoubleType(), True),
        StructField("timezone", StringType(), True),
        StructField("timezone_abbreviation", StringType(), True),
        StructField("utc_offset_seconds", IntegerType(), True),
        StructField(
            "current",
            StructType(
                [
                    StructField("time", StringType(), True),
                    StructField("interval", IntegerType(), True),
                    StructField("temperature_2m", DoubleType(), True),
                    StructField("relative_humidity_2m", DoubleType(), True),
                    StructField("apparent_temperature", DoubleType(), True),
                    StructField("is_day", IntegerType(), True),
                    StructField("precipitation", DoubleType(), True),
                    StructField("weather_code", IntegerType(), True),
                    StructField("wind_speed_10m", DoubleType(), True),
                ]
            ),
            True,
        ),
    ]
)

bronze_raw = spark.table("bronze_earthquake_weather_raw")

parsed_df = (
    bronze_raw.withColumn("usgs", F.from_json(F.col("usgs_feature_json"), usgs_feature_schema))
    .withColumn("weather", F.from_json(F.col("open_meteo_weather_json"), weather_schema))
    .select(
        F.coalesce(F.col("event_id"), F.col("usgs.id")).alias("event_id"),
        F.lower(F.coalesce(F.col("usgs.properties.net"), F.lit("unknown"))).alias("network_code"),
        F.lower(F.coalesce(F.col("usgs.properties.status"), F.lit("unknown"))).alias("status_code"),
        F.col("usgs.properties.place").alias("place_name"),
        F.col("usgs.geometry.coordinates").getItem(1).alias("latitude"),
        F.col("usgs.geometry.coordinates").getItem(0).alias("longitude"),
        F.col("usgs.geometry.coordinates").getItem(2).alias("depth_km"),
        F.col("usgs.properties.mag").alias("magnitude"),
        F.coalesce(F.col("usgs.properties.magType"), F.lit("unknown")).alias("mag_type"),
        (F.col("usgs.properties.time") / 1000.0).cast("timestamp").alias("event_time_utc"),
        F.coalesce(
            (F.col("usgs.properties.updated") / 1000.0).cast("timestamp"),
            (F.col("usgs.properties.time") / 1000.0).cast("timestamp"),
        ).alias("updated_time_utc"),
        F.when(F.col("usgs.properties.tsunami") == 1, F.lit(1)).otherwise(F.lit(0)).alias("tsunami_flag"),
        F.lower(F.coalesce(F.col("usgs.properties.alert"), F.lit("none"))).alias("alert_level"),
        F.col("usgs.properties.sig").alias("significance"),
        F.col("usgs.properties.felt").alias("felt_reports"),
        F.coalesce(F.col("usgs.properties.type"), F.lit("earthquake")).alias("event_type"),
        F.col("usgs.properties.url").alias("usgs_url"),
        F.col("weather.elevation").alias("elevation_m"),
        F.col("weather.timezone").alias("timezone"),
        F.col("weather.current.time").alias("weather_observed_time"),
        F.col("weather.current.temperature_2m").alias("temperature_c"),
        F.col("weather.current.apparent_temperature").alias("apparent_temperature_c"),
        F.col("weather.current.relative_humidity_2m").alias("relative_humidity_pct"),
        F.col("weather.current.precipitation").alias("precipitation_mm"),
        F.col("weather.current.wind_speed_10m").alias("wind_speed_kmh"),
        F.col("weather.current.weather_code").alias("wmo_code"),
        F.col("weather.current.is_day").alias("is_day"),
        F.col("record_hash"),
        F.col("batch_id"),
        F.col("ingested_at_utc"),
    )
)

# Data Quality Gate: validate primary key, timestamps, and geographic bounds
valid_condition = (
    F.col("event_id").isNotNull()
    & F.col("event_time_utc").isNotNull()
    & F.col("latitude").between(-90.0, 90.0)
    & F.col("longitude").between(-180.0, 180.0)
)

quarantine_df = parsed_df.filter(~valid_condition).withColumn(
    "quarantine_reason", F.lit("Failed Silver DQ gate: missing key/timestamp or out-of-range coordinates")
)
quarantine_df.write.format("delta").mode("overwrite").saveAsTable("silver_quarantine_events")

# Deduplicate within Bronze batch history keeping newest updated_time_utc per event_id
dedup_window = Window.partitionBy("event_id").orderBy(
    F.col("updated_time_utc").desc(),
    F.col("ingested_at_utc").desc(),
)

silver_staged = (
    parsed_df.filter(valid_condition)
    .withColumn("_rn", F.row_number().over(dedup_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("coord_key", F.format_string("%.4f,%.4f", F.col("latitude"), F.col("longitude")))
    .withColumn(
        "country_or_state",
        F.when(F.col("place_name").contains(","), F.trim(F.element_at(F.split(F.col("place_name"), ","), -1)))
        .otherwise(F.lit(None).cast("string")),
    )
    .withColumn(
        "region_parsed",
        F.when(
            F.col("place_name").contains(" of "),
            F.trim(F.split(F.split(F.col("place_name"), ",")[0], " of ").getItem(1)),
        ).otherwise(F.col("place_name")),
    )
)

silver_staged.createOrReplaceTempView("silver_staged_updates")

# Initialize target Delta table on first run, then MERGE idempotently
spark.sql(
    """
    CREATE TABLE IF NOT EXISTS silver_earthquake_weather
    USING DELTA
    AS SELECT * FROM silver_staged_updates WHERE 1 = 0
    """
)

spark.sql(
    """
    MERGE INTO silver_earthquake_weather AS target
    USING silver_staged_updates AS source
    ON target.event_id = source.event_id
    WHEN MATCHED AND (
        source.updated_time_utc > target.updated_time_utc
        OR (source.updated_time_utc = target.updated_time_utc AND source.record_hash <> target.record_hash)
    ) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
)

total_silver = spark.table("silver_earthquake_weather").count()
quarantined_cnt = spark.table("silver_quarantine_events").count()
print(f"Silver MERGE complete: silver_earthquake_weather={total_silver} rows, quarantined={quarantined_cnt} rows.")
display(spark.table("silver_earthquake_weather").orderBy(F.col("magnitude").desc()).limit(10))

