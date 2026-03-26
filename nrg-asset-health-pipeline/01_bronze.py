# Databricks notebook source
# MAGIC %md
# MAGIC # NRG Asset Health - Bronze Layer
# MAGIC
# MAGIC Raw data ingestion with minimal transformation. Adds ingestion metadata
# MAGIC (timestamp, source) and lands data as-is into bronze tables.

# COMMAND ----------

CATALOG = "ardemo_classic_dnubtw_catalog"
SCHEMA_SOURCE = "nrg_asset_health"
SCHEMA_BRONZE = "nrg_asset_health_bronze"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_BRONZE}")

print(f"Source: {CATALOG}.{SCHEMA_SOURCE}")
print(f"Target: {CATALOG}.{SCHEMA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest all source tables into Bronze
# MAGIC
# MAGIC For each source table we:
# MAGIC 1. Read the raw data as-is
# MAGIC 2. Add `_bronze_ingested_at` timestamp and `_bronze_source` metadata
# MAGIC 3. Write to bronze schema using MERGE (idempotent / re-runnable)

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

source_tables = {
    "assets":              "asset_id",
    "sensor_readings":     "reading_id",
    "maintenance_records": "maintenance_id",
    "alerts":              "alert_id",
    "asset_health_scores": "score_id",
    "service_requests":    "request_id",
}

ingestion_ts = datetime.utcnow().isoformat()

for table_name, pk in source_tables.items():
    print(f"\n{'='*60}")
    print(f"Ingesting: {table_name}")

    # Read from source
    df = spark.read.table(f"{CATALOG}.{SCHEMA_SOURCE}.{table_name}")

    # Add bronze metadata columns
    df_bronze = (
        df
        .withColumn("_bronze_ingested_at", F.lit(ingestion_ts).cast("timestamp"))
        .withColumn("_bronze_source", F.lit(f"{CATALOG}.{SCHEMA_SOURCE}.{table_name}"))
    )

    # Create bronze table if not exists, then MERGE for idempotency
    target_table = f"{CATALOG}.{SCHEMA_BRONZE}.{table_name}"

    if not spark.catalog.tableExists(target_table):
        print(f"  Creating table: {target_table}")
        df_bronze.write.format("delta").saveAsTable(target_table)
    else:
        print(f"  Merging into existing table: {target_table}")
        df_bronze.createOrReplaceTempView(f"_src_{table_name}")

        spark.sql(f"""
            MERGE INTO {target_table} AS tgt
            USING _src_{table_name} AS src
            ON tgt.{pk} = src.{pk}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

    row_count = spark.read.table(target_table).count()
    print(f"  Done. Row count: {row_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Bronze Tables

# COMMAND ----------

print(f"\n{'='*60}")
print(f"Bronze Layer Summary - {CATALOG}.{SCHEMA_BRONZE}")
print(f"{'='*60}")

for table_name in source_tables:
    count = spark.read.table(f"{CATALOG}.{SCHEMA_BRONZE}.{table_name}").count()
    print(f"  {table_name:30s} {count:>10,} rows")
