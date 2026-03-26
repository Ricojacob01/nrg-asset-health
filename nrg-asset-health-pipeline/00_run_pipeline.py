# Databricks notebook source
# MAGIC %md
# MAGIC # NRG Asset Health - Full Medallion Pipeline
# MAGIC
# MAGIC Orchestrates the Bronze → Silver → Gold pipeline in sequence.
# MAGIC
# MAGIC | Layer | Schema | Description |
# MAGIC |-------|--------|-------------|
# MAGIC | **Bronze** | `nrg_asset_health_bronze` | Raw ingestion with metadata |
# MAGIC | **Silver** | `nrg_asset_health_silver` | Cleansed, validated, enriched |
# MAGIC | **Gold** | `nrg_asset_health_gold` | Business aggregates for the app |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Bronze Layer

# COMMAND ----------

# MAGIC %run ./01_bronze

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Silver Layer

# COMMAND ----------

# MAGIC %run ./02_silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Gold Layer

# COMMAND ----------

# MAGIC %run ./03_gold

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Complete
# MAGIC
# MAGIC All three layers have been processed. The Gold tables are ready for the NRG Asset Health app:
# MAGIC
# MAGIC | Gold Table | Purpose |
# MAGIC |------------|---------|
# MAGIC | `asset_summary` | Main app view - one row per asset with latest health, alerts, costs |
# MAGIC | `daily_site_metrics` | Site-level daily KPIs |
# MAGIC | `sensor_daily_stats` | Sensor aggregations per asset/day |
# MAGIC | `maintenance_cost_analysis` | Cost breakdowns by asset/type/month |
# MAGIC | `alert_response_metrics` | Alert SLA and response tracking |
# MAGIC | `asset_risk_trends` | 7-day rolling health trends per asset |
