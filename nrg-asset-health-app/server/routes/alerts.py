"""Alerts endpoints."""
from fastapi import APIRouter, Query
from typing import Optional

router = APIRouter(tags=["alerts"])


@router.get("/alerts")
async def list_alerts(
    severity: Optional[str] = Query(default=None),
    acknowledged: Optional[bool] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
):
    from server.sql_client import get_alerts_list
    return await get_alerts_list(severity=severity, acknowledged=acknowledged, limit=limit)
