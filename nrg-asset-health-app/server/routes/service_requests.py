"""Service request endpoints."""
from fastapi import APIRouter, Query
from pydantic import BaseModel
from typing import Optional

router = APIRouter(tags=["service-requests"])


class CreateServiceRequest(BaseModel):
    asset_id: str
    request_type: str
    priority: str = "medium"
    description: str
    assigned_to: Optional[str] = None


@router.get("/service-requests")
async def list_service_requests(
    status: Optional[str] = Query(default=None),
    priority: Optional[str] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
):
    from server.sql_client import get_service_requests
    return await get_service_requests(status=status, priority=priority, limit=limit)


@router.post("/service-requests")
async def create_service_request(body: CreateServiceRequest):
    from server.sql_client import create_service_request
    result = await create_service_request(
        asset_id=body.asset_id,
        request_type=body.request_type,
        priority=body.priority,
        description=body.description,
        assigned_to=body.assigned_to,
    )
    return result[0] if result else {"status": "created"}


@router.get("/service-requests/asset/{asset_id}")
async def asset_service_requests(asset_id: str):
    from server.sql_client import get_asset_service_requests
    return await get_asset_service_requests(asset_id)
