"""Migration-path API – central source/destination/path selection.

Exposes the registry, the per-client active path, page visibility, and
the snowflake_to_fabric type-mapping table. This is the API backing the
UI's migration-path indicator and nav gating.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel
from fastapi import APIRouter, HTTPException

from app.services.migration_path_service import MigrationPathService
from app.services.type_mapping_service import TypeMappingService

router = APIRouter()
_svc = MigrationPathService()
_types = TypeMappingService()


@router.get("/registry")
def get_registry():
    """Return all sources, destinations and paths."""
    reg = _svc.registry()
    return {
        "sources": {k: v.model_dump() for k, v in reg.sources.items()},
        "destinations": {k: v.model_dump() for k, v in reg.destinations.items()},
        "paths": {k: v.model_dump() for k, v in reg.paths.items()},
        "default_path": reg.default_path_key(),
    }


@router.get("/{client_id}")
def get_client_path(client_id: str):
    """Return the active path context for a client (drives the UI)."""
    return _svc.path_context(client_id)


class SetPathRequest(BaseModel):
    migration_path: str
    source_type: Optional[str] = None


@router.put("/{client_id}")
def set_client_path(client_id: str, req: SetPathRequest):
    try:
        path = _svc.set_client_path(client_id, req.migration_path, req.source_type)
    except ValueError as exc:
        raise HTTPException(404, str(exc))
    return {"success": True, "migration_path": path.key, "context": _svc.path_context(client_id)}


@router.get("/{client_id}/visible-pages")
def visible_pages(client_id: str):
    return {"visible_pages": _svc.visible_pages(client_id)}


@router.get("/type-mappings/{path_key}")
def type_mappings(path_key: str):
    """Return the source→target type-mapping table for a path."""
    return _types.mapping_table(path_key)
