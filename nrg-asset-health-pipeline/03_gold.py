# Databricks notebook source
# MAGIC %md
# MAGIC # NRG Asset Health - Gold Layer
# MAGIC
# MAGIC Business-ready aggregated tables optimized for the NRG Asset Health app:
# MAGIC 1. **asset_summary** - One row per asset with latest health, alert counts, maintenance cost
# MAGIC 2. **daily_site_metrics** - Daily KPIs per site (health, alerts, costs)
# MAGIC 3. **sensor_daily_stats** - Daily sensor statistics per asset & sensor type
# MAGIC 4. **maintenance_cost_analysis** - Maintenance cost aggregations by asset, type, period
# MAGIC 5. **alert_response_metrics** - Alert acknowledgement and response SLA tracking
# MAGIC 6. **asset_risk_trends** - Rolling risk trends per asset for time-series analysis

# COMMAND ----------

CATALOG = "ardemo_classic_dnubtw_catalog"
SCHEMA_SILVER = "nrg_asset_health_silver"
SCHEMA_GOLD = "nrg_asset_health_gold"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_GOLD}")

print(f"Source: {CATALOG}.{SCHEMA_SILVER}")
print(f"Target: {CATALOG}.{SCHEMA_GOLD}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Asset Summary (One Row Per Asset - App Main View)

# COMMAND ----------

# Latest health score per asset
df_latest_health = (
    spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.asset_health_scores")
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("asset_id").orderBy(F.col("score_date").desc())
    ))
    .filter(F.col("_rn") == 1)
    .select(
        "asset_id", "health_score", "temperature_score", "pressure_score",
        "vibration_score", "flow_rate_score", "risk_level", "score_date"
    )
    .withColumnRenamed("score_date", "latest_score_date")
)

# Alert counts (last 30 days)
df_alert_counts = (
    spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.alerts")
    .filter(F.col("alert_timestamp") >= F.date_sub(F.current_date(), 30))
    .groupBy("asset_id")
    .agg(
        F.count("*").alias("alerts_last_30d"),
        F.sum(F.when(F.col("severity") == "CRITICAL", 1).otherwise(0)).alias("critical_alerts_last_30d"),
        F.sum(F.when(F.col("is_acknowledged") == False, 1).otherwise(0)).alias("unacknowledged_alerts"),
    )
)

# Maintenance costs (last 12 months)
df_maint_costs = (
    spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.maintenance_records")
    .filter(F.col("scheduled_date") >= F.add_months(F.current_date(), -12))
    .groupBy("asset_id")
    .agg(
        F.round(F.sum("cost_usd"), 2).alias("maintenance_cost_12m"),
        F.count("*").alias("maintenance_count_12m"),
        F.sum(F.when(F.col("_dq_is_overdue") == True, 1).otherwise(0)).alias("overdue_maintenance_count"),
    )
)

# Open service requests
df_open_sr = (
    spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.service_requests")
    .filter(~F.col("status").isin("COMPLETED", "CLOSED", "RESOLVED"))
    .groupBy("asset_id")
    .agg(
        F.count("*").alias("open_service_requests"),
        F.sum(F.when(F.col("priority").isin("CRITICAL", "HIGH"), 1).otherwise(0)).alias("high_priority_open_sr"),
    )
)

# Assemble asset summary
df_assets = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets")

df_asset_summary = (
    df_assets
    .join(df_latest_health, on="asset_id", how="left")
    .join(df_alert_counts, on="asset_id", how="left")
    .join(df_maint_costs, on="asset_id", how="left")
    .join(df_open_sr, on="asset_id", how="left")
    .fillna(0, subset=[
        "alerts_last_30d", "critical_alerts_last_30d", "unacknowledged_alerts",
        "maintenance_cost_12m", "maintenance_count_12m", "overdue_maintenance_count",
        "open_service_requests", "high_priority_open_sr"
    ])
    .withColumn("_gold_processed_at", F.current_timestamp())
)

df_asset_summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_GOLD}.asset_summary"
)

print(f"Gold asset_summary: {df_asset_summary.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Daily Site Metrics (Site-Level KPIs)

# COMMAND ----------

df_health = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.asset_health_scores")
df_alerts_s = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.alerts")
df_maint_s = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.maintenance_records")

# Health by site & day
df_site_health = (
    df_health
    .groupBy("site_name", "country", "score_date")
    .agg(
        F.round(F.avg("health_score"), 2).alias("avg_health_score"),
        F.round(F.min("health_score"), 2).alias("min_health_score"),
        F.count(F.when(F.col("risk_level") == "CRITICAL", True)).alias("critical_asset_count"),
        F.count("asset_id").alias("total_assets_scored"),
    )
)

# Alerts by site & day
df_site_alerts = (
    df_alerts_s
    .withColumn("alert_date", F.to_date("alert_timestamp"))
    .groupBy("site_name", "country", "alert_date")
    .agg(
        F.count("*").alias("total_alerts"),
        F.sum(F.when(F.col("severity") == "CRITICAL", 1).otherwise(0)).alias("critical_alerts"),
        F.round(F.avg("ack_time_minutes"), 1).alias("avg_ack_time_minutes"),
    )
    .withColumnRenamed("alert_date", "score_date")
)

# Maintenance cost by site & day
df_site_maint = (
    df_maint_s
    .withColumn("maint_date", F.coalesce("completed_date", "scheduled_date"))
    .groupBy("asset_id", "maint_date")
    .agg(F.sum("cost_usd").alias("cost_usd"))
    .join(
        spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets").select("asset_id", "site_name", "country"),
        on="asset_id", how="left"
    )
    .groupBy("site_name", "country", "maint_date")
    .agg(F.round(F.sum("cost_usd"), 2).alias("maintenance_cost"))
    .withColumnRenamed("maint_date", "score_date")
)

df_daily_site = (
    df_site_health
    .join(df_site_alerts, on=["site_name", "country", "score_date"], how="full")
    .join(df_site_maint, on=["site_name", "country", "score_date"], how="full")
    .fillna(0)
    .withColumnRenamed("score_date", "metric_date")
    .withColumn("_gold_processed_at", F.current_timestamp())
)

df_daily_site.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_GOLD}.daily_site_metrics"
)

print(f"Gold daily_site_metrics: {df_daily_site.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Sensor Daily Stats (Per Asset, Per Sensor Type, Per Day)

# COMMAND ----------

df_sensors = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.sensor_readings")

df_sensor_stats = (
    df_sensors
    .filter(F.col("_dq_is_outlier") == False)
    .groupBy("asset_id", "asset_name", "asset_type", "site_name", "country", "sensor_type", "unit", "reading_date")
    .agg(
        F.round(F.avg("value"), 4).alias("avg_value"),
        F.round(F.min("value"), 4).alias("min_value"),
        F.round(F.max("value"), 4).alias("max_value"),
        F.round(F.stddev("value"), 4).alias("stddev_value"),
        F.count("*").alias("reading_count"),
        F.sum(F.when(F.col("is_anomaly") == True, 1).otherwise(0)).alias("anomaly_count"),
    )
    .withColumn("anomaly_rate", F.round(F.col("anomaly_count") / F.col("reading_count"), 4))
    .withColumn("_gold_processed_at", F.current_timestamp())
)

df_sensor_stats.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_GOLD}.sensor_daily_stats"
)

print(f"Gold sensor_daily_stats: {df_sensor_stats.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Maintenance Cost Analysis

# COMMAND ----------

df_maint = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.maintenance_records")
df_assets_ref = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.assets").select(
    "asset_id", "asset_name", "asset_type", "site_name", "country"
)

df_cost_analysis = (
    df_maint
    .join(df_assets_ref, on="asset_id", how="left")
    .withColumn("month", F.date_trunc("month", F.coalesce("completed_date", "scheduled_date")))
    .groupBy("asset_id", "asset_name", "asset_type", "site_name", "country", "maintenance_type", "month")
    .agg(
        F.round(F.sum("cost_usd"), 2).alias("total_cost"),
        F.count("*").alias("work_order_count"),
        F.round(F.avg("cost_usd"), 2).alias("avg_cost_per_wo"),
        F.round(F.avg("turnaround_days"), 1).alias("avg_turnaround_days"),
        F.sum(F.when(F.col("_dq_is_overdue") == True, 1).otherwise(0)).alias("overdue_count"),
    )
    .withColumn("_gold_processed_at", F.current_timestamp())
)

df_cost_analysis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_GOLD}.maintenance_cost_analysis"
)

print(f"Gold maintenance_cost_analysis: {df_cost_analysis.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Alert Response Metrics

# COMMAND ----------

df_alerts = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.alerts")

df_alert_metrics = (
    df_alerts
    .withColumn("alert_date", F.to_date("alert_timestamp"))
    .groupBy("asset_id", "asset_name", "asset_type", "site_name", "country", "severity", "alert_type", "alert_date")
    .agg(
        F.count("*").alias("alert_count"),
        F.sum(F.when(F.col("is_acknowledged") == True, 1).otherwise(0)).alias("acknowledged_count"),
        F.round(F.avg("ack_time_minutes"), 1).alias("avg_ack_time_minutes"),
        F.round(F.min("ack_time_minutes"), 1).alias("min_ack_time_minutes"),
        F.round(F.max("ack_time_minutes"), 1).alias("max_ack_time_minutes"),
    )
    .withColumn("ack_rate", F.round(F.col("acknowledged_count") / F.col("alert_count"), 4))
    .withColumn("_gold_processed_at", F.current_timestamp())
)

df_alert_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_GOLD}.alert_response_metrics"
)

print(f"Gold alert_response_metrics: {df_alert_metrics.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Asset Risk Trends (7-Day Rolling Averages)

# COMMAND ----------

df_scores = spark.read.table(f"{CATALOG}.{SCHEMA_SILVER}.asset_health_scores")

window_7d = Window.partitionBy("asset_id").orderBy("score_date").rowsBetween(-6, 0)

df_risk_trends = (
    df_scores
    .withColumn("health_score_7d_avg", F.round(F.avg("health_score").over(window_7d), 2))
    .withColumn("health_score_7d_min", F.round(F.min("health_score").over(window_7d), 2))
    .withColumn("temp_score_7d_avg", F.round(F.avg("temperature_score").over(window_7d), 2))
    .withColumn("pressure_score_7d_avg", F.round(F.avg("pressure_score").over(window_7d), 2))
    .withColumn("vibration_score_7d_avg", F.round(F.avg("vibration_score").over(window_7d), 2))
    # Daily change
    .withColumn("prev_health_score", F.lag("health_score", 1).over(
        Window.partitionBy("asset_id").orderBy("score_date")
    ))
    .withColumn("health_score_change", F.round(F.col("health_score") - F.col("prev_health_score"), 2))
    # Trend direction
    .withColumn("trend",
        F.when(F.col("health_score_change") > 2, "IMPROVING")
        .when(F.col("health_score_change") < -2, "DEGRADING")
        .otherwise("STABLE")
    )
    .drop("prev_health_score")
    .withColumn("_gold_processed_at", F.current_timestamp())
)

df_risk_trends.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA_GOLD}.asset_risk_trends"
)

print(f"Gold asset_risk_trends: {df_risk_trends.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer Summary

# COMMAND ----------

gold_tables = [
    "asset_summary", "daily_site_metrics", "sensor_daily_stats",
    "maintenance_cost_analysis", "alert_response_metrics", "asset_risk_trends"
]

print(f"\n{'='*60}")
print(f"Gold Layer Summary - {CATALOG}.{SCHEMA_GOLD}")
print(f"{'='*60}")
for t in gold_tables:
    count = spark.read.table(f"{CATALOG}.{SCHEMA_GOLD}.{t}").count()
    print(f"  {t:35s} {count:>10,} rows")
