# Databricks notebook source
# MAGIC %md
# MAGIC # NRG Asset Health - Silver Layer
# MAGIC
# MAGIC Cleansed, validated, and enriched data. This layer:
# MAGIC - Deduplicates records
# MAGIC - Applies data quality checks and flags
# MAGIC - Enriches sensor readings with asset metadata
# MAGIC - Standardizes data types and null handling

# COMMAND ----------

CATALOG = "ardemo_classic_dnubtw_catalog"
SCHEMA_BRONZE = "nrg_asset_health_bronze"
SCHEMA_SILVER = "nrg_asset_health_silver"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_SILVER}")

print(f"Source: {CATALOG}.{SCHEMA_BRONZE}")
print(f"Target: {CATALOG}.{SCHEMA_SILVER}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Silver Assets (Cleansed Master Data)

# COMMAND ----------

df_assets = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.assets")

df_assets_silver = (
    df_assets
    # Deduplicate on primary key, keep latest ingestion
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("asset_id").orderBy(F.col("_bronze_ingested_at").desc())
    ))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    # Standardize status values
    .withColumn("status", F.upper(F.trim(F.col("status"))))
    # Flag assets missing critical fields
    .withColumn("_dq_has_location", F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    .withColumn("_dq_has_install_date", F.col("install_date").isNotNull())
    # Calculate asset age in years
    .withColumn("asset_age_years",
        F.round(F.datediff(F.current_date(), F.col("install_date")) / 365.25, 1)
    )
    # Drop bronze metadata
    .drop("_bronze_ingested_at", "_bronze_source")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_assets_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_SILVER}.assets"
)

print(f"Silver assets: {df_assets_silver.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver Sensor Readings (Cleansed + Enriched with Asset Info)

# COMMAND ----------

df_sensors = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.sensor_readings")
df_assets_ref = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets").select(
    "asset_id", "asset_name", "asset_type", "site_name", "country"
)

df_sensors_silver = (
    df_sensors
    # Deduplicate
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("reading_id").orderBy(F.col("_bronze_ingested_at").desc())
    ))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    # Filter out null values (bad sensor reads)
    .filter(F.col("value").isNotNull())
    # DQ: flag extreme outliers (values beyond 5 std devs from mean per sensor_type)
    .withColumn("_mean", F.avg("value").over(Window.partitionBy("sensor_type")))
    .withColumn("_stddev", F.stddev("value").over(Window.partitionBy("sensor_type")))
    .withColumn("_dq_is_outlier",
        F.abs(F.col("value") - F.col("_mean")) > (5 * F.col("_stddev"))
    )
    .drop("_mean", "_stddev")
    # Extract time components for downstream aggregations
    .withColumn("reading_date", F.to_date("reading_timestamp"))
    .withColumn("reading_hour", F.hour("reading_timestamp"))
    # Enrich with asset metadata
    .join(df_assets_ref, on="asset_id", how="left")
    # Drop bronze metadata
    .drop("_bronze_ingested_at", "_bronze_source")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_sensors_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_SILVER}.sensor_readings"
)

print(f"Silver sensor_readings: {df_sensors_silver.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver Maintenance Records (Cleansed + Calculated Fields)

# COMMAND ----------

df_maint = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.maintenance_records")

df_maint_silver = (
    df_maint
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("maintenance_id").orderBy(F.col("_bronze_ingested_at").desc())
    ))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    # Standardize status
    .withColumn("status", F.upper(F.trim(F.col("status"))))
    # Calculate turnaround time (days between scheduled and completed)
    .withColumn("turnaround_days",
        F.when(F.col("completed_date").isNotNull(),
            F.datediff(F.col("completed_date"), F.col("scheduled_date"))
        )
    )
    # Flag overdue maintenance (completed after scheduled or still open past scheduled)
    .withColumn("_dq_is_overdue",
        F.when(F.col("completed_date").isNotNull(),
            F.col("completed_date") > F.col("scheduled_date")
        ).otherwise(
            F.col("scheduled_date") < F.current_date()
        )
    )
    # Cost validation
    .withColumn("_dq_valid_cost", F.col("cost_usd").isNotNull() & (F.col("cost_usd") >= 0))
    .drop("_bronze_ingested_at", "_bronze_source")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_maint_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_SILVER}.maintenance_records"
)

print(f"Silver maintenance_records: {df_maint_silver.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver Alerts (Cleansed + Enriched)

# COMMAND ----------

df_alerts = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.alerts")

df_alerts_silver = (
    df_alerts
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("alert_id").orderBy(F.col("_bronze_ingested_at").desc())
    ))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    # Standardize severity
    .withColumn("severity", F.upper(F.trim(F.col("severity"))))
    # Calculate time to acknowledge
    .withColumn("ack_time_minutes",
        F.when(F.col("acknowledged_at").isNotNull(),
            F.round((F.unix_timestamp("acknowledged_at") - F.unix_timestamp("alert_timestamp")) / 60.0, 1)
        )
    )
    # Enrich with asset info
    .join(
        spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets").select(
            "asset_id", "asset_name", "asset_type", "site_name", "country"
        ),
        on="asset_id", how="left"
    )
    .drop("_bronze_ingested_at", "_bronze_source")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_alerts_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_SILVER}.alerts"
)

print(f"Silver alerts: {df_alerts_silver.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Silver Health Scores (Cleansed + Enriched)

# COMMAND ----------

df_scores = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.asset_health_scores")

df_scores_silver = (
    df_scores
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("score_id").orderBy(F.col("_bronze_ingested_at").desc())
    ))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    # Standardize risk level
    .withColumn("risk_level", F.upper(F.trim(F.col("risk_level"))))
    # Validate score ranges (0-100)
    .withColumn("_dq_valid_health_score",
        (F.col("health_score") >= 0) & (F.col("health_score") <= 100)
    )
    # Enrich with asset info
    .join(
        spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets").select(
            "asset_id", "asset_name", "asset_type", "site_name", "country"
        ),
        on="asset_id", how="left"
    )
    .drop("_bronze_ingested_at", "_bronze_source")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_scores_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_SILVER}.asset_health_scores"
)

print(f"Silver asset_health_scores: {df_scores_silver.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Silver Service Requests (Cleansed)

# COMMAND ----------

df_sr = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.service_requests")

df_sr_silver = (
    df_sr
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("request_id").orderBy(F.col("_bronze_ingested_at").desc())
    ))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("status", F.upper(F.trim(F.col("status"))))
    .withColumn("priority", F.upper(F.trim(F.col("priority"))))
    # Resolution time in hours
    .withColumn("resolution_hours",
        F.when(F.col("completed_at").isNotNull(),
            F.round((F.unix_timestamp("completed_at") - F.unix_timestamp("created_at")) / 3600.0, 1)
        )
    )
    # Enrich with asset info
    .join(
        spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets").select(
            "asset_id", "asset_name", "asset_type", "site_name", "country"
        ),
        on="asset_id", how="left"
    )
    .drop("_bronze_ingested_at", "_bronze_source")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_sr_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_SILVER}.service_requests"
)

print(f"Silver service_requests: {df_sr_silver.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer Summary

# COMMAND ----------

tables = ["assets", "sensor_readings", "maintenance_records", "alerts", "asset_health_scores", "service_requests"]

print(f"\n{'='*60}")
print(f"Silver Layer Summary - {CATALOG}.{SCHEMA_SILVER}")
print(f"{'='*60}")
for t in tables:
    count = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.{t}").count()
    print(f"  {t:30s} {count:>10,} rows")
