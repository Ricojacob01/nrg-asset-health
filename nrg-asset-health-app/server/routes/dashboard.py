"""Dashboard overview endpoints."""
from fastapi import APIRouter, Query

router = APIRouter(tags=["dashboard"])


@router.get("/dashboard/overview")
async def dashboard_overview():
    from server.sql_client import get_dashboard_overview
    return await get_dashboard_overview()


@router.get("/dashboard/status-breakdown")
async def status_breakdown():
    from server.sql_client import get_asset_status_breakdown
    return await get_asset_status_breakdown()


@router.get("/dashboard/health-trend")
async def health_trend(days: int = Query(default=30, ge=1, le=365)):
    from server.sql_client import get_health_trend
    return await get_health_trend(days=days)
