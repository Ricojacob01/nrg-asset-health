# Databricks notebook source
# MAGIC %md
# MAGIC # NRG Asset Health - Genie Space
# MAGIC
# MAGIC Creates (or updates) a Genie space over the **gold** layer so users can ask
# MAGIC natural-language questions about asset health, alerts, sensors, and maintenance.
# MAGIC
# MAGIC The space is scoped to the six business-facing gold tables:
# MAGIC
# MAGIC | Table | Grain | Purpose |
# MAGIC |-------|-------|---------|
# MAGIC | `asset_summary` | one row / asset | latest health, risk, alerts, cost rollups |
# MAGIC | `asset_risk_trends` | asset / day | daily scores + 7-day rolling trends |
# MAGIC | `sensor_daily_stats` | asset / sensor / day | sensor aggregates + anomaly counts |
# MAGIC | `maintenance_cost_analysis` | asset / type / month | maintenance cost breakdowns |
# MAGIC | `alert_response_metrics` | asset / alert_type / day | alert volumes + ack SLA |
# MAGIC | `daily_site_metrics` | site / day | site-level KPI rollups |
# MAGIC
# MAGIC The created space id is written to `CATALOG.SCHEMA_GOLD._genie_space` so the app
# MAGIC can look it up, and printed at the end for `app.yaml`'s `GENIE_SPACE_ID`.

# COMMAND ----------

CATALOG      = "classic_stable_paco_catalog"
SCHEMA_GOLD  = "nrg_asset_health_gold"
WAREHOUSE_ID = "18479908b6be4949"

# Where the space shows up in the workspace tree
PARENT_PATH  = "/Users/rico.martinez@databricks.com/nrg-asset-health/nrg-asset-health-genie"

TITLE       = "NRG Asset Health Genie"
DESCRIPTION = ("Natural-language Q&A over NRG asset-health gold tables: health scores, "
               "risk levels, sensor anomalies, alerts, and maintenance costs across LATAM "
               "oil & gas facilities.")

FQ = lambda t: f"{CATALOG}.{SCHEMA_GOLD}.{t}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the serialized space
# MAGIC
# MAGIC Uses the plain REST shape (`version: 2`) so this notebook is self-contained and
# MAGIC does not depend on the genie-rooms helper being on the cluster.

# COMMAND ----------

import json, uuid

def _id() -> str:
    return uuid.uuid4().hex

def _text(s):  # text fields are lists of strings
    return [s]

def _sql(s):   # sql fields are lists of lines
    return s.strip().split("\n")

tables = [
    "alert_response_metrics",
    "asset_risk_trends",
    "asset_summary",
    "daily_site_metrics",
    "maintenance_cost_analysis",
    "sensor_daily_stats",
]  # kept sorted by identifier per Genie conventions

instructions = (
    "This space answers questions about the health of industrial energy assets "
    "(pumps, compressors, turbines, pipelines) across Latin American oil & gas sites.\n"
    "- For 'current' or 'latest' status of an asset or the fleet, use asset_summary "
    "(one row per asset; health_score 0-100, risk_level in HEALTHY/WARNING/CRITICAL).\n"
    "- For trends over time, use asset_risk_trends (health_score_7d_avg, trend).\n"
    "- For sensor behaviour and anomalies, use sensor_daily_stats "
    "(sensor_type, avg_value, anomaly_count, anomaly_rate).\n"
    "- For alert volume and acknowledgement SLA, use alert_response_metrics "
    "(alert_count, ack_rate, avg_ack_time_minutes).\n"
    "- For maintenance spend, use maintenance_cost_analysis (total_cost, work_order_count, overdue_count).\n"
    "- For site rollups, use daily_site_metrics.\n"
    "Lower health_score means worse condition. Always state the site or asset the answer refers to. "
    "Ignore columns prefixed with an underscore (internal lineage/DQ metadata)."
)

serialized = {
    "version": 2,
    "config": {
        "sample_questions": [
            {"id": _id(), "question": _text("How many assets are in each risk level?")},
            {"id": _id(), "question": _text("Which 10 assets have the lowest health score right now?")},
            {"id": _id(), "question": _text("What is the total maintenance cost by site in the last 12 months?")},
            {"id": _id(), "question": _text("Which sensor types have the highest anomaly rate?")},
        ]
    },
    "data_sources": {
        "tables": [{"identifier": FQ(t)} for t in tables]
    },
    "instructions": {
        "text_instructions": [{"id": _id(), "content": _text(instructions)}],
        "example_question_sqls": [
            {
                "id": _id(),
                "question": _text("How many assets are in each risk level?"),
                "sql": _sql(
                    f"SELECT risk_level, COUNT(*) AS asset_count\n"
                    f"FROM {FQ('asset_summary')}\n"
                    f"WHERE risk_level IS NOT NULL\n"
                    f"GROUP BY risk_level\n"
                    f"ORDER BY asset_count DESC"
                ),
            },
            {
                "id": _id(),
                "question": _text("Which 10 assets have the lowest health score?"),
                "sql": _sql(
                    f"SELECT asset_id, asset_name, site_name, country, health_score, risk_level\n"
                    f"FROM {FQ('asset_summary')}\n"
                    f"ORDER BY health_score ASC\n"
                    f"LIMIT 10"
                ),
            },
            {
                "id": _id(),
                "question": _text("Total maintenance cost by site over the last 12 months"),
                "sql": _sql(
                    f"SELECT site_name, country, ROUND(SUM(total_cost), 0) AS maintenance_cost_12m\n"
                    f"FROM {FQ('maintenance_cost_analysis')}\n"
                    f"WHERE month >= add_months(current_date(), -12)\n"
                    f"GROUP BY site_name, country\n"
                    f"ORDER BY maintenance_cost_12m DESC"
                ),
            },
            {
                "id": _id(),
                "question": _text("Sensor types ranked by average anomaly rate"),
                "sql": _sql(
                    f"SELECT sensor_type, ROUND(AVG(anomaly_rate), 4) AS avg_anomaly_rate,\n"
                    f"       SUM(anomaly_count) AS total_anomalies\n"
                    f"FROM {FQ('sensor_daily_stats')}\n"
                    f"GROUP BY sensor_type\n"
                    f"ORDER BY avg_anomaly_rate DESC"
                ),
            },
        ],
    },
}

# The Genie export proto requires id-bearing lists to be sorted by id.
serialized["config"]["sample_questions"].sort(key=lambda x: x["id"])
serialized["instructions"]["text_instructions"].sort(key=lambda x: x["id"])
serialized["instructions"]["example_question_sqls"].sort(key=lambda x: x["id"])
# data_sources.tables already sorted by identifier (kept sorted above).

serialized_space = json.dumps(serialized)
print(f"serialized_space built: {len(serialized_space)} chars, {len(tables)} tables")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create or update the space via the Genie REST API
# MAGIC
# MAGIC Uses the Databricks SDK's `WorkspaceClient`, which auto-authenticates inside a
# MAGIC notebook. `api_client.do()` issues the generic REST calls, and `w.config.host`
# MAGIC gives us the workspace URL — this avoids the Py4J-blocked notebook `tags()` call
# MAGIC that fails on serverless compute.

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w    = WorkspaceClient()
HOST = w.config.host

# Idempotency: if we recorded a space id previously, PATCH it; otherwise POST a new one.
existing_id = None
try:
    existing_id = (
        spark.table(f"{CATALOG}.{SCHEMA_GOLD}._genie_space")
        .orderBy("created_at", ascending=False)
        .limit(1)
        .collect()[0]["space_id"]
    )
    print(f"Found recorded space id: {existing_id}")
except Exception:
    print("No recorded space id; will create a new space.")

body = {
    "title": TITLE,
    "description": DESCRIPTION,
    "parent_path": PARENT_PATH,
    "warehouse_id": WAREHOUSE_ID,
    "serialized_space": serialized_space,
}

if existing_id:
    space  = w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{existing_id}", body=body)
    action = "PATCH"
else:
    space  = w.api_client.do("POST", "/api/2.0/genie/spaces", body=body)
    action = "POST"

space_id = space.get("space_id") or existing_id
print(f"{action} -> space_id = {space_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Record the space id + round-trip verify

# COMMAND ----------

from pyspark.sql import functions as F

(
    spark.createDataFrame([(space_id, TITLE)], ["space_id", "title"])
    .withColumn("created_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.{SCHEMA_GOLD}._genie_space")
)

verify = w.api_client.do(
    "GET", f"/api/2.0/genie/spaces/{space_id}",
    query={"include_serialized_space": "true"},
)
vs = json.loads(verify.get("serialized_space", "{}"))
print("Verified space:")
print("  title      :", verify.get("title"))
print("  tables     :", [t["identifier"] for t in vs.get("data_sources", {}).get("tables", [])])
print("  examples   :", len(vs.get("instructions", {}).get("example_question_sqls", [])))
print()
print("=" * 70)
print(f"GENIE_SPACE_ID = {space_id}")
print(f"Space URL      = {HOST}/genie/rooms/{space_id}")
print("=" * 70)
print("Add this to app.yaml env as GENIE_SPACE_ID, then redeploy the app.")
