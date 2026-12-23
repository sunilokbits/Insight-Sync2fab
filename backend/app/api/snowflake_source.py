"""Analytics-source API – connection management + metadata discovery.

Backs the Connection page's Snowflake/Azure Synapse source form and the
Assessment cart's discovery of databases / schemas / tables / views.
Kept at the historical ``/api/snowflake-source`` URL prefix for backward
compatibility with every existing UI consumer (Job Configuration, Data
Movement, Conversion, Validation, Settings); the underlying service now
dispatches to Snowflake OR Azure Synapse based on the connection's
``source_type``.
"""

from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, HTTPException

from app.models.source_model import SourceConnection, SourceConfig, SourceType
from app.services.client_service import ClientService
from app.api import _secrets
from app.services.snowflake_source_service import SnowflakeSourceService, _CONNECTOR_BY_TYPE

logger = logging.getLogger(__name__)

router = APIRouter()
_svc = SnowflakeSourceService()
_clients = ClientService()

_ANALYTICS_SOURCE_TYPES = (SourceType.SNOWFLAKE, SourceType.AZURE_SYNAPSE)


# ── Connection management ─────────────────────────────────────────

@router.post("/{client_id}/connection")
def save_analytics_source(client_id: str, conn: SourceConnection):
    """Create/update the analytics source connection (Snowflake or Azure
    Synapse — whichever ``conn.source_type`` specifies) for a client."""
    cfg = _clients.get_client(client_id)
    if not cfg:
        raise HTTPException(404, "Client not found")
    if conn.source_type not in _ANALYTICS_SOURCE_TYPES:
        raise HTTPException(400, f"Unsupported analytics source type: {conn.source_type}")
    conn.client_id = client_id
    idx = next(
        (i for i, s in enumerate(cfg.sources)
         if s.connection.source_id == conn.source_id
         or s.connection.source_type in _ANALYTICS_SOURCE_TYPES),
        None,
    )
    # A blank or masked password means "unchanged" — the browser never receives it.
    _secrets.keep_source_password(conn, cfg.sources[idx].connection if idx is not None else None)
    sc = SourceConfig(connection=conn, selected_tables=[])
    if idx is not None:
        sc.selected_tables = cfg.sources[idx].selected_tables
        cfg.sources[idx] = sc
    else:
        cfg.sources.append(sc)
    # Keep the central selection in sync
    cfg.source_type = conn.source_type.value
    _clients.update_client(client_id, cfg)
    return {"success": True, "source_id": conn.source_id}


@router.post("/{client_id}/test")
def test_analytics_source(client_id: str):
    try:
        return _svc.test_connection(client_id)
    except ValueError as exc:
        return {"success": False, "message": str(exc)}


class DirectTestRequest(SourceConnection):
    pass


@router.post("/test-direct")
def test_analytics_source_direct(conn: DirectTestRequest):
    """Test a Snowflake/Synapse source using raw form values (no save)."""
    connector = _CONNECTOR_BY_TYPE.get(conn.source_type)
    if not connector:
        return {"success": False, "message": f"Unsupported analytics source type: {conn.source_type}"}
    return connector.test_connection(conn)


# ── Metadata discovery ────────────────────────────────────────────

@router.get("/{client_id}/databases")
def list_databases(client_id: str):
    try:
        return {"databases": _svc.discover_databases(client_id)}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Discovery failed: {exc}")


@router.get("/{client_id}/schemas")
def list_schemas(client_id: str, database: str):
    try:
        return {"database": database, "schemas": _svc.discover_schemas(client_id, database)}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Discovery failed: {exc}")


@router.get("/{client_id}/tables")
def list_tables(client_id: str, database: str, schema: Optional[str] = None):
    try:
        return {"database": database, "schema": schema, "tables": _svc.discover_tables(client_id, database, schema)}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Discovery failed: {exc}")


@router.get("/{client_id}/views")
def list_views(client_id: str, database: str, schema: Optional[str] = None):
    try:
        return {"database": database, "schema": schema, "views": _svc.discover_views(client_id, database, schema)}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Discovery failed: {exc}")


@router.get("/{client_id}/discover")
def discover_all(client_id: str, database: str, schema: Optional[str] = None):
    """One-shot discovery: schemas + tables + views for a database."""
    try:
        return _svc.discover_all(client_id, database, schema)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Discovery failed: {exc}")


@router.get("/{client_id}/columns")
def get_columns(client_id: str, database: str, schema: str, table: str):
    try:
        return {"columns": _svc.get_columns(client_id, database, schema, table)}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Column fetch failed: {exc}")
