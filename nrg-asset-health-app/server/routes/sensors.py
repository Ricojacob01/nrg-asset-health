"""Sensor readings endpoints."""
from fastapi import APIRouter, Query
from typing import Optional

router = APIRouter(tags=["sensors"])


@router.get("/sensors/{asset_id}")
async def sensor_readings(
    asset_id: str,
    sensor_type: Optional[str] = Query(default=None),
    days: int = Query(default=7, ge=1, le=90),
):
    from server.sql_client import get_sensor_readings
    return await get_sensor_readings(asset_id, sensor_type=sensor_type, days=days)
