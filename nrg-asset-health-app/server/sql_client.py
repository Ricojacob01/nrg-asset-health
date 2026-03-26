"""SQL Warehouse client for querying NRG asset health data.

Uses the medallion architecture:
- Gold layer (SCHEMA_GOLD) for all read queries (pre-aggregated, enriched)
- Source layer (SCHEMA) for writes only (service requests)
"""
import os
import aiohttp
from .config import get_oauth_token, get_workspace_host

CATALOG = os.environ.get("CATALOG", "")
SCHEMA = os.environ.get("SCHEMA", "")
SCHEMA_GOLD = os.environ.get("SCHEMA_GOLD", "")
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "")


async def execute_sql(query: str) -> list[dict]:
    host = get_workspace_host()
    token = get_oauth_token()
    url = f"{host}/api/2.0/sql/statements/"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = {
        "warehouse_id": WAREHOUSE_ID,
        "statement": query,
        "wait_timeout": "30s",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload, headers=headers) as resp:
            data = await resp.json()
            if data.get("status", {}).get("state") != "SUCCEEDED":
                error = data.get("status", {}).get("error", {}).get("message", "Unknown error")
                raise RuntimeError(f"SQL error: {error}")
            manifest = data.get("manifest", {})
            columns = [c["name"] for c in manifest.get("schema", {}).get("columns", [])]
            rows = data.get("result", {}).get("data_array", [])
            return [dict(zip(columns, row)) for row in rows]


# ---------------------------------------------------------------------------
# Dashboard (gold.asset_summary, gold.asset_risk_trends)
# ---------------------------------------------------------------------------

async def get_dashboard_overview() -> dict:
    """Returns: total_assets, active_alerts, avg_health_score, maintenance_due."""
    q = f"""
    SELECT
      COUNT(*) as total_assets,
      SUM(unacknowledged_alerts) as active_alerts,
      ROUND(AVG(health_score), 1) as avg_health_score,
      SUM(overdue_maintenance_count) as maintenance_due
    FROM {CATALOG}.{SCHEMA_GOLD}.asset_summary
    """
    rows = await execute_sql(q)
    return rows[0] if rows else {}


async def get_asset_status_breakdown() -> list[dict]:
    """Returns: [{risk_level, count}]."""
    q = f"""
    SELECT risk_level, COUNT(*) as count
    FROM {CATALOG}.{SCHEMA_GOLD}.asset_summary
    WHERE risk_level IS NOT NULL
    GROUP BY risk_level
    ORDER BY count DESC
    """
    return await execute_sql(q)


async def get_health_trend(days: int = 30) -> list[dict]:
    """Returns: [{score_date, avg_score}]."""
    q = f"""
    WITH latest AS (
      SELECT MAX(score_date) as max_dt FROM {CATALOG}.{SCHEMA_GOLD}.asset_risk_trends
    )
    SELECT
      t.score_date,
      ROUND(AVG(t.health_score), 1) as avg_score
    FROM {CATALOG}.{SCHEMA_GOLD}.asset_risk_trends t
    CROSS JOIN latest l
    WHERE t.score_date >= l.max_dt - INTERVAL {days} DAY
    GROUP BY t.score_date
    ORDER BY t.score_date
    """
    return await execute_sql(q)


# ---------------------------------------------------------------------------
# Assets (gold.asset_summary)
# ---------------------------------------------------------------------------

async def get_assets_list() -> list[dict]:
    """All assets with latest health_score and risk_level."""
    q = f"""
    SELECT asset_id, asset_name, asset_type, site_name, country,
           latitude, longitude, install_date, status, manufacturer, model,
           rated_capacity, last_inspection_date,
           health_score, risk_level
    FROM {CATALOG}.{SCHEMA_GOLD}.asset_summary
    ORDER BY asset_id
    """
    return await execute_sql(q)


async def get_asset_detail(asset_id: str) -> dict:
    """Single asset with latest component scores."""
    q = f"""
    SELECT asset_id, asset_name, asset_type, site_name, country,
           latitude, longitude, install_date, status, manufacturer, model,
           rated_capacity, last_inspection_date, asset_age_years,
           health_score, risk_level, latest_score_date as score_date,
           temperature_score, pressure_score, vibration_score, flow_rate_score,
           alerts_last_30d, critical_alerts_last_30d, unacknowledged_alerts,
           maintenance_cost_12m, maintenance_count_12m, overdue_maintenance_count,
           open_service_requests, high_priority_open_sr
    FROM {CATALOG}.{SCHEMA_GOLD}.asset_summary
    WHERE asset_id = '{asset_id}'
    """
    rows = await execute_sql(q)
    return rows[0] if rows else {}


async def get_assets_for_map() -> list[dict]:
    """Assets with lat, lon, risk_level for map markers."""
    q = f"""
    SELECT asset_id, asset_name, latitude, longitude,
           asset_type, risk_level, health_score
    FROM {CATALOG}.{SCHEMA_GOLD}.asset_summary
    ORDER BY asset_id
    """
    return await execute_sql(q)


# ---------------------------------------------------------------------------
# Sensors (gold.sensor_daily_stats)
# Aliases columns to match frontend expectations:
#   reading_date      -> reading_timestamp
#   avg_value         -> value
#   anomaly_count > 0 -> is_anomaly
# ---------------------------------------------------------------------------

async def get_sensor_readings(asset_id: str, sensor_type: str = None, days: int = 7) -> list[dict]:
    """Daily sensor stats from gold layer, shaped to match frontend expectations."""
    type_filter = f"AND sensor_type = '{sensor_type}'" if sensor_type else ""
    q = f"""
    WITH latest AS (
      SELECT MAX(reading_date) as max_dt
      FROM {CATALOG}.{SCHEMA_GOLD}.sensor_daily_stats
      WHERE asset_id = '{asset_id}'
    )
    SELECT
      CONCAT(asset_id, '-', sensor_type, '-', reading_date) as reading_id,
      s.sensor_type,
      s.avg_value as value,
      s.unit,
      CAST(s.reading_date AS STRING) as reading_timestamp,
      CASE WHEN s.anomaly_count > 0 THEN true ELSE false END as is_anomaly,
      false as is_outlier
    FROM {CATALOG}.{SCHEMA_GOLD}.sensor_daily_stats s
    CROSS JOIN latest l
    WHERE s.asset_id = '{asset_id}'
      AND s.reading_date >= l.max_dt - INTERVAL {days} DAY
      {type_filter}
    ORDER BY s.reading_date DESC
    """
    return await execute_sql(q)


# ---------------------------------------------------------------------------
# Alerts (gold.alert_response_metrics)
# Expands aggregated rows into individual-style records for the frontend.
# ---------------------------------------------------------------------------

async def get_alerts_list(severity: str = None, acknowledged: bool = None, limit: int = 100) -> list[dict]:
    """Alerts from gold layer, shaped to match frontend expectations."""
    filters = []
    if severity:
        filters.append(f"LOWER(severity) = '{severity.lower()}'")
    if acknowledged is True:
        filters.append("ack_rate = 1.0")
    elif acknowledged is False:
        filters.append("ack_rate < 1.0")
    where = f"WHERE {' AND '.join(filters)}" if filters else ""
    q = f"""
    SELECT
      CONCAT(asset_id, '-', alert_type, '-', alert_date) as alert_id,
      asset_id,
      asset_name,
      LOWER(severity) as severity,
      alert_type,
      CONCAT(
        UPPER(SUBSTR(REPLACE(alert_type, '_', ' '), 1, 1)),
        SUBSTR(REPLACE(alert_type, '_', ' '), 2),
        ' on ', asset_name,
        ' - ', alert_count, ' occurrence(s) on ', alert_date
      ) as message,
      CAST(alert_date AS STRING) as alert_timestamp,
      CASE WHEN ack_rate >= 1.0 THEN true ELSE false END as is_acknowledged,
      CASE WHEN ack_rate >= 1.0 THEN 'Acknowledged' ELSE NULL END as acknowledged_by,
      NULL as acknowledged_at,
      avg_ack_time_minutes as ack_time_minutes
    FROM {CATALOG}.{SCHEMA_GOLD}.alert_response_metrics
    {where}
    ORDER BY alert_date DESC
    LIMIT {limit}
    """
    return await execute_sql(q)


# ---------------------------------------------------------------------------
# Maintenance (gold.maintenance_cost_analysis)
# ---------------------------------------------------------------------------

async def get_asset_maintenance(asset_id: str) -> list[dict]:
    """Maintenance cost analysis from gold layer, shaped for frontend."""
    q = f"""
    SELECT
      CONCAT(asset_id, '-', maintenance_type, '-', month) as maintenance_id,
      asset_id,
      maintenance_type,
      CONCAT(maintenance_type, ' - ', work_order_count, ' work orders') as description,
      CASE WHEN overdue_count > 0 THEN 'overdue' ELSE 'completed' END as status,
      CAST(month AS STRING) as scheduled_date,
      CAST(month AS STRING) as completed_date,
      total_cost as cost_usd,
      'Multiple' as technician,
      avg_turnaround_days as turnaround_days,
      CASE WHEN overdue_count > 0 THEN true ELSE false END as is_overdue
    FROM {CATALOG}.{SCHEMA_GOLD}.maintenance_cost_analysis
    WHERE asset_id = '{asset_id}'
    ORDER BY month DESC
    """
    return await execute_sql(q)


# ---------------------------------------------------------------------------
# Service Requests (source schema for writes, gold for reads if available)
# Service requests use the source schema since they need write access.
# ---------------------------------------------------------------------------

async def get_service_requests(status: str = None, priority: str = None, limit: int = 100) -> list[dict]:
    """Service requests from source schema."""
    filters = []
    if status:
        filters.append(f"status = '{status}'")
    if priority:
        filters.append(f"priority = '{priority}'")
    where = f"WHERE {' AND '.join(filters)}" if filters else ""
    q = f"""
    SELECT request_id, asset_id, NULL as asset_name, request_type, priority, description, status,
           assigned_to, created_at, updated_at, completed_at, resolution_notes,
           NULL as resolution_hours
    FROM {CATALOG}.{SCHEMA}.service_requests
    {where}
    ORDER BY created_at DESC
    LIMIT {limit}
    """
    return await execute_sql(q)


async def get_asset_service_requests(asset_id: str) -> list[dict]:
    """Service requests for a specific asset from source schema."""
    q = f"""
    SELECT request_id, asset_id, NULL as asset_name, request_type, priority, description, status,
           assigned_to, created_at, updated_at, completed_at, resolution_notes,
           NULL as resolution_hours
    FROM {CATALOG}.{SCHEMA}.service_requests
    WHERE asset_id = '{asset_id}'
    ORDER BY created_at DESC
    """
    return await execute_sql(q)


async def create_service_request(asset_id: str, request_type: str, priority: str, description: str, assigned_to: str = None) -> list[dict]:
    """Create a new service request in source schema (writes go to source)."""
    assigned_clause = f"'{assigned_to}'" if assigned_to else "NULL"
    q = f"""
    INSERT INTO {CATALOG}.{SCHEMA}.service_requests
      (asset_id, request_type, priority, description, status, assigned_to, created_at)
    VALUES ('{asset_id}', '{request_type}', '{priority}', '{description}', 'open', {assigned_clause}, CURRENT_TIMESTAMP())
    """
    await execute_sql(q)
    q2 = f"""
    SELECT request_id, asset_id, request_type, priority, description, status,
           assigned_to, created_at, updated_at, completed_at, resolution_notes
    FROM {CATALOG}.{SCHEMA}.service_requests
    WHERE asset_id = '{asset_id}' AND request_type = '{request_type}' AND description = '{description}'
    ORDER BY created_at DESC
    LIMIT 1
    """
    return await execute_sql(q2)
