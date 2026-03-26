"""Asset management endpoints."""
from fastapi import APIRouter

router = APIRouter(tags=["assets"])


@router.get("/assets")
async def list_assets():
    from server.sql_client import get_assets_list
    return await get_assets_list()


@router.get("/assets/map")
async def assets_map():
    from server.sql_client import get_assets_for_map
    return await get_assets_for_map()


@router.get("/assets/{asset_id}")
async def asset_detail(asset_id: str):
    from server.sql_client import get_asset_detail
    result = await get_asset_detail(asset_id)
    if not result:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Asset not found")
    return result


@router.get("/assets/{asset_id}/maintenance")
async def asset_maintenance(asset_id: str):
    from server.sql_client import get_asset_maintenance
    return await get_asset_maintenance(asset_id)
