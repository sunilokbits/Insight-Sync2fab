"""Snowflake → Fabric SQL object conversion API (views/procedures/functions).

Powers the "ConvertSqltoFabric" tab on the Snowflake → Fabric path's
Conversion cart.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from app.models.conversion_model import (
    FabricSqlConversionReport, FabricSqlConvertRequest, FabricSqlDeployRequest,
)
from app.services.fabric_sql_conversion_service import FabricSqlConversionService

router = APIRouter()
_svc = FabricSqlConversionService()


@router.get("/{client_id}/objects")
def list_objects(client_id: str, database: str = Query(...), schema: str = Query(None)):
    try:
        return _svc.list_objects(client_id, database, schema)
    except ValueError as exc:
        raise HTTPException(400, str(exc))


@router.post("/{client_id}/convert", response_model=FabricSqlConversionReport)
def convert_objects(client_id: str, req: FabricSqlConvertRequest):
    try:
        return _svc.convert_objects(client_id, req.database, req.objects)
    except ValueError as exc:
        raise HTTPException(400, str(exc))


@router.post("/{client_id}/deploy")
def deploy_object(client_id: str, req: FabricSqlDeployRequest):
    result = _svc.deploy_object(client_id, req.object_type, req.schema_name, req.name, req.ddl)
    if not result["success"]:
        raise HTTPException(400, result.get("error", "Deploy failed"))
    return result
