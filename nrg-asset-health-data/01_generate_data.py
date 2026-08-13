# Databricks notebook source
# MAGIC %md
# MAGIC # NRG Asset Health Monitor - Data Generation
# MAGIC
# MAGIC Generates 5 Delta tables for the NRG Asset Health Monitor application:
# MAGIC 1. **assets** - ~150 equipment records across Latin American O&G facilities
# MAGIC 2. **sensor_readings** - ~500K time-series sensor measurements
# MAGIC 3. **maintenance_records** - ~2000 maintenance work orders
# MAGIC 4. **alerts** - ~5000 alert events
# MAGIC 5. **asset_health_scores** - ~13500 daily health scores (150 assets x 90 days)

# COMMAND ----------

CATALOG = "classic_stable_paco_catalog"
SCHEMA = "nrg_asset_health"

# Catalog already exists in the workspace, just use it
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")

print(f"Using {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Assets Table (~150 rows)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
import time

# ---------------------------------------------------------------------------
# Reference data kept small - these lists drive the cross-join / distribution
# ---------------------------------------------------------------------------

asset_type_prefixes = [
    ("pump", "PUMP"),
    ("compressor", "COMP"),
    ("turbine", "TURB"),
    ("pipeline", "PIPE"),
]

# 15 site definitions with country and bounding box (lat_min, lat_max, lon_min, lon_max)
sites = [
    ("Campos Basin Platform A",      "Brazil",    -25.0,  -22.0, -44.0, -40.0),
    ("Campos Basin Platform B",      "Brazil",    -25.0,  -22.0, -44.0, -40.0),
    ("Santos Basin FPSO",            "Brazil",    -28.0,  -24.0, -48.0, -44.0),
    ("Recôncavo Onshore Station",    "Brazil",    -13.5,  -12.0, -39.5, -38.0),
    ("Vaca Muerta Station 3",        "Argentina", -39.0,  -37.0, -70.0, -68.0),
    ("Vaca Muerta Station 7",        "Argentina", -39.0,  -37.0, -70.0, -68.0),
    ("Cerro Dragón Facility",        "Argentina", -46.0,  -44.0, -68.0, -66.0),
    ("PEMEX Cantarell Complex",      "Mexico",     19.0,   20.5, -93.0, -91.0),
    ("Ku-Maloob-Zaap Platform",      "Mexico",     19.0,   20.0, -93.0, -91.5),
    ("Burgos Basin Station",         "Mexico",     25.0,   27.0, -99.5, -98.0),
    ("Caño Limón Field Station",     "Colombia",    6.5,    7.5, -72.0, -70.5),
    ("Cusiana-Cupiagua Complex",     "Colombia",    4.5,    5.5, -73.0, -72.0),
    ("Rubiales Processing Plant",    "Colombia",    3.0,    4.0, -72.0, -71.0),
    ("Magallanes Offshore Terminal", "Chile",     -54.0,  -52.0, -72.0, -70.0),
    ("Salar de Atacama Facility",    "Chile",     -24.0,  -22.5, -69.0, -67.5),
]

manufacturers_models = [
    ("GE",           ["LM2500", "LM6000", "Frame 7EA", "CF6-80"]),
    ("Siemens",      ["SGT-800", "SGT-400", "STC-SV", "STC-GV"]),
    ("Caterpillar",  ["C32", "3516E", "G3520H", "CG260-16"]),
    ("Rolls-Royce",  ["RB211", "Trent 60", "MT30", "Bergen B35"]),
    ("ABB",          ["HXR 500", "ACS880", "Azipod", "Turbocharger A100"]),
]

# Build a flat list of manufacturer-model pairs
mfg_model_rows = []
idx = 0
for mfg, models in manufacturers_models:
    for mdl in models:
        mfg_model_rows.append((idx, mfg, mdl))
        idx += 1
mfg_model_schema = StructType([
    StructField("mm_idx", IntegerType()),
    StructField("manufacturer", StringType()),
    StructField("model", StringType()),
])
df_mfg = spark.createDataFrame(mfg_model_rows, schema=mfg_model_schema)
num_mfg = len(mfg_model_rows)

# Create sites dataframe
site_schema = StructType([
    StructField("site_name", StringType()),
    StructField("country", StringType()),
    StructField("lat_min", DoubleType()),
    StructField("lat_max", DoubleType()),
    StructField("lon_min", DoubleType()),
    StructField("lon_max", DoubleType()),
])
df_sites = spark.createDataFrame(sites, schema=site_schema)

# Create asset type dataframe
atype_schema = StructType([
    StructField("asset_type", StringType()),
    StructField("prefix", StringType()),
])
df_atypes = spark.createDataFrame(asset_type_prefixes, schema=atype_schema)

# Cross-join sites x asset_types, then assign row numbers to get ~150 assets
num_assets = 150
num_sites = len(sites)
num_types = len(asset_type_prefixes)

df_assets_base = (
    spark.range(num_assets)
    .withColumn("seed", F.rand(seed=42))
    .withColumn("site_idx", (F.col("id") % num_sites).cast("int"))
    .withColumn("type_idx", ((F.col("id") / num_sites).cast("int") % num_types).cast("int"))
)
df_assets_base = df_assets_base.withColumn(
    "type_seq",
    F.row_number().over(Window.partitionBy("type_idx").orderBy("id"))
)

# Join with sites
df_sites_indexed = df_sites.withColumn(
    "site_idx",
    F.row_number().over(Window.orderBy(F.lit(1))) - 1
)
df_atypes_indexed = df_atypes.withColumn(
    "type_idx",
    F.row_number().over(Window.orderBy(F.lit(1))) - 1
)

df_assets = (
    df_assets_base
    .join(df_sites_indexed, "site_idx", "inner")
    .join(df_atypes_indexed, "type_idx", "inner")
)

# Build asset_id like PUMP-001
df_assets = df_assets.withColumn(
    "asset_id",
    F.concat(F.col("prefix"), F.lit("-"), F.lpad(F.col("type_seq").cast("string"), 3, "0"))
)

# Asset name
df_assets = df_assets.withColumn(
    "asset_name",
    F.concat(
        F.initcap(F.col("asset_type")),
        F.lit(" Unit "),
        F.col("type_seq").cast("string"),
        F.lit(" - "),
        F.col("site_name")
    )
)

# GPS coordinates - random within bounding box
df_assets = (
    df_assets
    .withColumn("latitude",  F.col("lat_min") + F.rand(seed=101) * (F.col("lat_max") - F.col("lat_min")))
    .withColumn("longitude", F.col("lon_min") + F.rand(seed=202) * (F.col("lon_max") - F.col("lon_min")))
)

# Install date: random between 2015-01-01 and 2023-12-31
days_range = (2023 - 2015) * 365  # ~2920 days
df_assets = df_assets.withColumn(
    "install_date",
    F.date_add(F.lit("2015-01-01"), (F.rand(seed=303) * days_range).cast("int"))
)

# Status: operational 80%, maintenance 15%, offline 5%
df_assets = df_assets.withColumn(
    "status",
    F.when(F.rand(seed=404) < 0.80, F.lit("operational"))
     .when(F.rand(seed=404) < 0.9375, F.lit("maintenance"))  # 0.15/0.20 of remainder
     .otherwise(F.lit("offline"))
)

# Manufacturer & model (deterministic assignment based on id)
df_assets = df_assets.withColumn("mm_idx", (F.col("id") * 7 % num_mfg).cast("int"))
df_assets = df_assets.join(df_mfg, "mm_idx", "inner")

# Rated capacity (varies by type)
df_assets = df_assets.withColumn(
    "rated_capacity",
    F.when(F.col("asset_type") == "pump", 800 + F.rand(seed=505) * 1200)
     .when(F.col("asset_type") == "compressor", 2000 + F.rand(seed=505) * 3000)
     .when(F.col("asset_type") == "turbine", 5000 + F.rand(seed=505) * 15000)
     .otherwise(3000 + F.rand(seed=505) * 7000)  # pipeline throughput
)
df_assets = df_assets.withColumn("rated_capacity", F.round(F.col("rated_capacity"), 1))

# Last inspection date: within last 6 months from today
df_assets = df_assets.withColumn(
    "last_inspection_date",
    F.date_sub(F.current_date(), (F.rand(seed=606) * 180).cast("int"))
)

# Select final columns
df_assets_final = df_assets.select(
    "asset_id", "asset_name", "asset_type", "site_name", "country",
    "latitude", "longitude",
    F.col("install_date").cast("date"),
    "status", "manufacturer", "model", "rated_capacity",
    F.col("last_inspection_date").cast("date"),
)

df_assets_final.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.assets")
print(f"assets: {spark.table(f'{CATALOG}.{SCHEMA}.assets').count()} rows written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Sensor Readings (~500K rows)

# COMMAND ----------

# Reload assets for FK reference
df_assets_ref = spark.table(f"{CATALOG}.{SCHEMA}.assets").select("asset_id", "asset_type")

# Decide which ~40 assets get 15-min intervals (high-frequency), rest get hourly
w = Window.orderBy("asset_id")
df_assets_freq = (
    df_assets_ref
    .withColumn("rn", F.row_number().over(w))
    .withColumn("is_high_freq", F.col("rn") <= 40)
    .drop("rn")
)

# Time range: last 90 days
# Target: ~500K total rows
# Strategy: sample slots to control volume
num_days = 90

# Use epoch-based timestamp generation (serverless compatible)
base_ts = int(time.time()) - (num_days * 86400)  # 90 days ago in epoch seconds

df_days = spark.range(num_days).withColumnRenamed("id", "day_offset")
df_hours = spark.range(24).withColumnRenamed("id", "hour_offset")
df_quarters = spark.range(4).withColumnRenamed("id", "quarter")  # 0,15,30,45

# Sensor types
sensor_types = [
    ("temperature", "celsius"),
    ("pressure", "psi"),
    ("vibration", "mm_s"),
    ("flow_rate", "bbl_hr"),
]
df_sensors = spark.createDataFrame(sensor_types, ["sensor_type", "unit"])

# ---- High-frequency assets (15-min intervals, sample ~35% of slots) ----
df_hf_assets = df_assets_freq.filter(F.col("is_high_freq") == True).select("asset_id", "asset_type")

df_hf_readings = (
    df_hf_assets
    .crossJoin(df_sensors)
    .crossJoin(df_days)
    .crossJoin(df_hours)
    .crossJoin(df_quarters)
    .withColumn("keep", F.rand(seed=700))
    .filter(F.col("keep") < 0.35)
    .drop("keep")
)

# ---- Low-frequency assets (hourly, sample ~50% of slots) ----
df_lf_assets = df_assets_freq.filter(F.col("is_high_freq") == False).select("asset_id", "asset_type")

df_lf_readings = (
    df_lf_assets
    .crossJoin(df_sensors)
    .crossJoin(df_days)
    .crossJoin(df_hours)
    .withColumn("quarter", F.lit(0))
    .withColumn("keep", F.rand(seed=701))
    .filter(F.col("keep") < 0.50)
    .drop("keep")
)

# Union
df_readings = df_hf_readings.unionByName(df_lf_readings)

# Build timestamp using epoch math (serverless compatible - no INTERVAL expressions)
df_readings = df_readings.withColumn(
    "reading_timestamp",
    F.from_unixtime(
        F.lit(base_ts)
        + F.col("day_offset").cast("long") * 86400
        + F.col("hour_offset").cast("long") * 3600
        + F.col("quarter").cast("long") * 900
    ).cast("timestamp")
)

# Add some per-row randomness for value generation
df_readings = df_readings.withColumn("noise", F.rand(seed=800))
df_readings = df_readings.withColumn("anomaly_roll", F.rand(seed=801))
df_readings = df_readings.withColumn("is_anomaly", F.col("anomaly_roll") < 0.03)

# Generate realistic sensor values based on sensor_type and asset_type
# Normal ranges with noise; anomalies spike high
df_readings = df_readings.withColumn(
    "value",
    F.when(
        F.col("sensor_type") == "temperature",
        F.when(F.col("is_anomaly"), 120.0 + F.col("noise") * 30.0)
         .otherwise(60.0 + F.col("noise") * 35.0)
    ).when(
        F.col("sensor_type") == "pressure",
        F.when(F.col("is_anomaly"),
            F.when(F.col("noise") < 0.5, 80.0 + F.col("noise") * 60.0)
             .otherwise(320.0 + F.col("noise") * 80.0)
        ).otherwise(150.0 + F.col("noise") * 150.0)
    ).when(
        F.col("sensor_type") == "vibration",
        F.when(F.col("is_anomaly"), 15.0 + F.col("noise") * 10.0)
         .otherwise(1.0 + F.col("noise") * 4.0)
    ).otherwise(  # flow_rate
        F.when(F.col("is_anomaly"),
            F.when(F.col("noise") < 0.5, 100.0 + F.col("noise") * 300.0)
             .otherwise(2200.0 + F.col("noise") * 500.0)
        ).otherwise(500.0 + F.col("noise") * 1500.0)
    )
)
df_readings = df_readings.withColumn("value", F.round(F.col("value"), 2))

# Slight variation by asset_type (pumps run hotter, turbines vibrate more, etc.)
df_readings = df_readings.withColumn(
    "value",
    F.when(
        (F.col("asset_type") == "turbine") & (F.col("sensor_type") == "vibration") & (~F.col("is_anomaly")),
        F.col("value") * 1.3
    ).when(
        (F.col("asset_type") == "pump") & (F.col("sensor_type") == "temperature") & (~F.col("is_anomaly")),
        F.col("value") * 1.05
    ).otherwise(F.col("value"))
)
df_readings = df_readings.withColumn("value", F.round(F.col("value"), 2))

# Generate UUID reading_id
df_readings = df_readings.withColumn("reading_id", F.expr("uuid()"))

# Select final columns
df_readings_final = df_readings.select(
    "reading_id",
    "asset_id",
    "reading_timestamp",
    "sensor_type",
    "value",
    "unit",
    "is_anomaly",
)

df_readings_final.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.sensor_readings")
print(f"sensor_readings: {spark.table(f'{CATALOG}.{SCHEMA}.sensor_readings').count()} rows written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Maintenance Records (~2000 rows)

# COMMAND ----------

df_assets_ids = spark.table(f"{CATALOG}.{SCHEMA}.assets").select("asset_id")
num_maintenance = 2000

maintenance_types = ["preventive", "corrective", "predictive", "emergency"]
technicians = [
    "Carlos Mendoza", "Ana Silva", "Roberto García", "María Fernández",
    "Diego López", "Luciana Costa", "Pedro Ramírez", "Valentina Torres",
    "Jorge Herrera", "Camila Rojas", "Andrés Morales", "Isabella Vargas",
    "Felipe Castillo", "Gabriela Reyes", "Santiago Ortiz"
]

df_maint_base = (
    spark.range(num_maintenance)
    .withColumn("r1", F.rand(seed=900))
    .withColumn("r2", F.rand(seed=901))
    .withColumn("r3", F.rand(seed=902))
    .withColumn("r4", F.rand(seed=903))
    .withColumn("r5", F.rand(seed=904))
    .withColumn("r6", F.rand(seed=905))
)

# Assign to random asset
asset_count = df_assets_ids.count()
df_assets_numbered = df_assets_ids.withColumn("asset_rn", F.row_number().over(Window.orderBy("asset_id")) - 1)
df_maint_base = df_maint_base.withColumn("asset_rn", (F.col("r1") * asset_count).cast("int") % asset_count)
df_maint = df_maint_base.join(df_assets_numbered, "asset_rn", "inner")

# Maintenance type
df_maint = df_maint.withColumn(
    "maintenance_type",
    F.when(F.col("r2") < 0.35, F.lit("preventive"))
     .when(F.col("r2") < 0.60, F.lit("corrective"))
     .when(F.col("r2") < 0.85, F.lit("predictive"))
     .otherwise(F.lit("emergency"))
)

# Status distribution: completed 70%, scheduled 20%, overdue 10%
df_maint = df_maint.withColumn(
    "status",
    F.when(F.col("r3") < 0.65, F.lit("completed"))
     .when(F.col("r3") < 0.70, F.lit("in_progress"))
     .when(F.col("r3") < 0.90, F.lit("scheduled"))
     .otherwise(F.lit("overdue"))
)

# Dates depend on status
df_maint = df_maint.withColumn(
    "scheduled_date",
    F.when(F.col("status") == "completed",
        F.date_sub(F.current_date(), (1 + F.col("r4") * 179).cast("int"))
    ).when(F.col("status") == "scheduled",
        F.date_add(F.current_date(), (1 + F.col("r4") * 59).cast("int"))
    ).when(F.col("status") == "overdue",
        F.date_sub(F.current_date(), (1 + F.col("r4") * 29).cast("int"))
    ).otherwise(  # in_progress
        F.date_sub(F.current_date(), (F.col("r4") * 3).cast("int"))
    )
)

df_maint = df_maint.withColumn(
    "completed_date",
    F.when(F.col("status") == "completed",
        F.date_add(F.col("scheduled_date"), (F.col("r5") * 5).cast("int"))
    ).otherwise(F.lit(None).cast("date"))
)

# Cost
df_maint = df_maint.withColumn(
    "cost_usd",
    F.when(F.col("maintenance_type") == "emergency", 10000 + F.col("r5") * 40000)
     .when(F.col("maintenance_type") == "corrective", 5000 + F.col("r5") * 25000)
     .when(F.col("maintenance_type") == "predictive", 2000 + F.col("r5") * 15000)
     .otherwise(500 + F.col("r5") * 8000)  # preventive
)
df_maint = df_maint.withColumn("cost_usd", F.round(F.col("cost_usd"), 2))

# Technician
num_techs = len(technicians)
df_techs = spark.createDataFrame(
    [(i, t) for i, t in enumerate(technicians)],
    StructType([StructField("tech_idx", IntegerType()), StructField("technician", StringType())])
)
df_maint = df_maint.withColumn("tech_idx", (F.col("r6") * num_techs).cast("int") % num_techs)
df_maint = df_maint.join(df_techs, "tech_idx", "inner")

# Description
df_maint = df_maint.withColumn(
    "description",
    F.when(F.col("maintenance_type") == "preventive",
        F.concat(F.lit("Scheduled preventive maintenance - "), F.col("asset_id"))
    ).when(F.col("maintenance_type") == "corrective",
        F.concat(F.lit("Corrective repair for detected issue on "), F.col("asset_id"))
    ).when(F.col("maintenance_type") == "predictive",
        F.concat(F.lit("Predictive maintenance triggered by sensor anomaly on "), F.col("asset_id"))
    ).otherwise(
        F.concat(F.lit("Emergency intervention required for "), F.col("asset_id"))
    )
)

# Maintenance ID
df_maint = df_maint.withColumn("maintenance_id", F.expr("uuid()"))

df_maint_final = df_maint.select(
    "maintenance_id", "asset_id", "maintenance_type", "description",
    "scheduled_date", "completed_date", "cost_usd", "technician", "status"
)

df_maint_final.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.maintenance_records")
print(f"maintenance_records: {spark.table(f'{CATALOG}.{SCHEMA}.maintenance_records').count()} rows written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Alerts (~5000 rows)

# COMMAND ----------

num_alerts = 5000
df_assets_ids = spark.table(f"{CATALOG}.{SCHEMA}.assets").select("asset_id")
asset_count = df_assets_ids.count()
df_assets_numbered = df_assets_ids.withColumn("asset_rn", F.row_number().over(Window.orderBy("asset_id")) - 1)

alert_types_list = ["high_temperature", "high_vibration", "low_pressure", "flow_anomaly", "predicted_failure"]
acknowledgers = [
    "Carlos Mendoza", "Ana Silva", "Roberto García", "María Fernández",
    "Diego López", "Luciana Costa", "Supervisor: Pedro Ramírez",
    "Supervisor: Valentina Torres", "Control Room", "Auto-Acknowledged"
]

df_alerts_base = (
    spark.range(num_alerts)
    .withColumn("r1", F.rand(seed=1000))
    .withColumn("r2", F.rand(seed=1001))
    .withColumn("r3", F.rand(seed=1002))
    .withColumn("r4", F.rand(seed=1003))
    .withColumn("r5", F.rand(seed=1004))
    .withColumn("r6", F.rand(seed=1005))
    .withColumn("r7", F.rand(seed=1006))
)

# Assign asset
df_alerts_base = df_alerts_base.withColumn("asset_rn", (F.col("r1") * asset_count).cast("int") % asset_count)
df_alerts = df_alerts_base.join(df_assets_numbered, "asset_rn", "inner")

# Timestamp: random within last 90 days using epoch math (serverless compatible)
total_seconds_90d = 90 * 24 * 3600
now_epoch = int(time.time())
df_alerts = df_alerts.withColumn(
    "alert_timestamp",
    F.from_unixtime(
        F.lit(now_epoch) - (F.col("r2") * total_seconds_90d).cast("long")
    ).cast("timestamp")
)

# Severity: critical 10%, warning 30%, info 60%
df_alerts = df_alerts.withColumn(
    "severity",
    F.when(F.col("r3") < 0.10, F.lit("critical"))
     .when(F.col("r3") < 0.40, F.lit("warning"))
     .otherwise(F.lit("info"))
)

# Alert type
num_alert_types = len(alert_types_list)
df_alert_types = spark.createDataFrame(
    [(i, t) for i, t in enumerate(alert_types_list)],
    StructType([StructField("at_idx", IntegerType()), StructField("alert_type", StringType())])
)
df_alerts = df_alerts.withColumn("at_idx", (F.col("r4") * num_alert_types).cast("int") % num_alert_types)
df_alerts = df_alerts.join(df_alert_types, "at_idx", "inner")

# Message
df_alerts = df_alerts.withColumn(
    "message",
    F.when(F.col("alert_type") == "high_temperature",
        F.concat(F.lit("Temperature exceeded threshold on "), F.col("asset_id"),
                 F.lit(" - reading: "), F.round(120 + F.col("r5") * 30, 1).cast("string"), F.lit("°C"))
    ).when(F.col("alert_type") == "high_vibration",
        F.concat(F.lit("Vibration spike detected on "), F.col("asset_id"),
                 F.lit(" - reading: "), F.round(15 + F.col("r5") * 10, 1).cast("string"), F.lit(" mm/s"))
    ).when(F.col("alert_type") == "low_pressure",
        F.concat(F.lit("Pressure drop detected on "), F.col("asset_id"),
                 F.lit(" - reading: "), F.round(80 + F.col("r5") * 60, 1).cast("string"), F.lit(" psi"))
    ).when(F.col("alert_type") == "flow_anomaly",
        F.concat(F.lit("Abnormal flow rate on "), F.col("asset_id"),
                 F.lit(" - deviation: "), F.round(F.col("r5") * 40 + 10, 1).cast("string"), F.lit("%"))
    ).otherwise(
        F.concat(F.lit("Predictive model flagged potential failure on "), F.col("asset_id"),
                 F.lit(" within next "), (1 + (F.col("r5") * 14).cast("int")).cast("string"), F.lit(" days"))
    )
)

# Acknowledged: 70% true
df_alerts = df_alerts.withColumn("is_acknowledged", F.col("r6") < 0.70)

# Acknowledger and ack timestamp
num_ack = len(acknowledgers)
df_ack = spark.createDataFrame(
    [(i, a) for i, a in enumerate(acknowledgers)],
    StructType([StructField("ack_idx", IntegerType()), StructField("acknowledged_by", StringType())])
)
df_alerts = df_alerts.withColumn("ack_idx", (F.col("r7") * num_ack).cast("int") % num_ack)
df_alerts = df_alerts.join(df_ack, "ack_idx", "inner")

# If not acknowledged, null out the acknowledger fields
df_alerts = df_alerts.withColumn(
    "acknowledged_by",
    F.when(F.col("is_acknowledged"), F.col("acknowledged_by")).otherwise(F.lit(None))
)
df_alerts = df_alerts.withColumn(
    "acknowledged_at",
    F.when(
        F.col("is_acknowledged"),
        F.from_unixtime(
            F.unix_timestamp(F.col("alert_timestamp")) + (F.col("r7") * 7200).cast("long")
        ).cast("timestamp")
    ).otherwise(F.lit(None).cast("timestamp"))
)

df_alerts = df_alerts.withColumn("alert_id", F.expr("uuid()"))

df_alerts_final = df_alerts.select(
    "alert_id", "asset_id", "alert_timestamp", "severity", "alert_type",
    "message", "is_acknowledged", "acknowledged_by", "acknowledged_at"
)

df_alerts_final.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.alerts")
print(f"alerts: {spark.table(f'{CATALOG}.{SCHEMA}.alerts').count()} rows written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Asset Health Scores (~13,500 rows = 150 assets x 90 days)

# COMMAND ----------

df_assets_ids = spark.table(f"{CATALOG}.{SCHEMA}.assets").select("asset_id")
num_days = 90

# Cross join: every asset x every day in last 90 days
df_day_offsets = spark.range(num_days).withColumnRenamed("id", "day_offset")
df_health_base = df_assets_ids.crossJoin(df_day_offsets)

df_health_base = df_health_base.withColumn(
    "score_date",
    F.date_sub(F.current_date(), (num_days - F.col("day_offset")).cast("int"))
)

# Assign each asset a "health profile" bucket deterministically
# 60% healthy (base ~85-95), 30% warning (base ~55-75), 10% critical (base ~25-45)
df_health_base = df_health_base.withColumn(
    "asset_hash", F.abs(F.hash(F.col("asset_id"))) % 100
)
df_health_base = df_health_base.withColumn(
    "profile",
    F.when(F.col("asset_hash") < 60, F.lit("healthy"))
     .when(F.col("asset_hash") < 90, F.lit("warning"))
     .otherwise(F.lit("critical"))
)

# Base score per profile
df_health_base = df_health_base.withColumn(
    "base_score",
    F.when(F.col("profile") == "healthy", 85.0 + F.rand(seed=1100) * 10.0)
     .when(F.col("profile") == "warning", 55.0 + F.rand(seed=1100) * 20.0)
     .otherwise(25.0 + F.rand(seed=1100) * 20.0)
)

# Degradation trend: some assets degrade over the 90 days
df_health_base = df_health_base.withColumn(
    "degrades", (F.abs(F.hash(F.col("asset_id"), F.lit("degrade"))) % 100) < 40
)
df_health_base = df_health_base.withColumn(
    "degradation",
    F.when(
        F.col("degrades"),
        -(F.col("day_offset").cast("double") / num_days) * (5.0 + F.rand(seed=1101) * 15.0)
    ).otherwise(0.0)
)

# Daily noise
df_health_base = df_health_base.withColumn(
    "daily_noise", (F.rand(seed=1102) - 0.5) * 6.0  # +/- 3 points
)

# Compute health score
df_health_base = df_health_base.withColumn(
    "health_score",
    F.greatest(F.lit(0.0), F.least(F.lit(100.0),
        F.col("base_score") + F.col("degradation") + F.col("daily_noise")
    ))
)
df_health_base = df_health_base.withColumn("health_score", F.round(F.col("health_score"), 1))

# Component scores (correlated with health_score but with independent noise)
for component in ["temperature_score", "pressure_score", "vibration_score", "flow_rate_score"]:
    seed_val = hash(component) % 10000
    df_health_base = df_health_base.withColumn(
        component,
        F.greatest(F.lit(0.0), F.least(F.lit(100.0),
            F.col("health_score") + (F.rand(seed=seed_val) - 0.5) * 20.0
        ))
    )
    df_health_base = df_health_base.withColumn(component, F.round(F.col(component), 1))

# Risk level from health score
df_health_base = df_health_base.withColumn(
    "risk_level",
    F.when(F.col("health_score") >= 80, F.lit("healthy"))
     .when(F.col("health_score") >= 50, F.lit("warning"))
     .otherwise(F.lit("critical"))
)

df_health_base = df_health_base.withColumn("score_id", F.expr("uuid()"))

df_health_final = df_health_base.select(
    "score_id", "asset_id", "score_date", "health_score",
    "temperature_score", "pressure_score", "vibration_score", "flow_rate_score",
    "risk_level"
)

df_health_final.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.asset_health_scores")
print(f"asset_health_scores: {spark.table(f'{CATALOG}.{SCHEMA}.asset_health_scores').count()} rows written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimize Tables with Z-ORDER

# COMMAND ----------

spark.sql(f"OPTIMIZE {CATALOG}.{SCHEMA}.sensor_readings ZORDER BY (asset_id, reading_timestamp)")
print("Optimized sensor_readings")

spark.sql(f"OPTIMIZE {CATALOG}.{SCHEMA}.alerts ZORDER BY (asset_id, alert_timestamp)")
print("Optimized alerts")

spark.sql(f"OPTIMIZE {CATALOG}.{SCHEMA}.asset_health_scores ZORDER BY (asset_id, score_date)")
print("Optimized asset_health_scores")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification - Row Counts

# COMMAND ----------

tables = ["assets", "sensor_readings", "maintenance_records", "alerts", "asset_health_scores"]
print("=" * 55)
print(f"{'Table':<30} {'Row Count':>15}")
print("-" * 55)
total = 0
for t in tables:
    count = spark.table(f"{CATALOG}.{SCHEMA}.{t}").count()
    total += count
    print(f"{t:<30} {count:>15,}")
print("-" * 55)
print(f"{'TOTAL':<30} {total:>15,}")
print("=" * 55)
print(f"\nAll tables written to {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Service Requests (empty source table)
# MAGIC
# MAGIC Consumed by bronze -> silver -> gold and written to by the deployed app.
# MAGIC Starts empty; `request_id` is a generated identity column so the app can
# MAGIC INSERT without supplying it. The app populates rows live via its UI.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.service_requests (
  request_id       BIGINT GENERATED ALWAYS AS IDENTITY,
  asset_id         STRING,
  request_type     STRING,
  priority         STRING,
  description      STRING,
  status           STRING,
  assigned_to      STRING,
  created_at       TIMESTAMP,
  updated_at       TIMESTAMP,
  completed_at     TIMESTAMP,
  resolution_notes STRING
) USING DELTA
""")

sr_count = spark.table(f"{CATALOG}.{SCHEMA}.service_requests").count()
print(f"service_requests table ready: {sr_count} rows")
