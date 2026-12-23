"""Data Modeling Cart API – catalog browsing, Gold table design, SQL generation,
deploy, and ER diagram."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query
from typing import List, Dict

from app.models.data_modeling_model import (
    CreateModelRequest,
    UpdateModelRequest,
    GoldTableModel,
    CatalogResponse,
    ERDiagramData,
    PreviewSQL,
    ModelSummary,
)
from app.services.data_modeling_service import DataModelingService

router = APIRouter()
_svc = DataModelingService()


# ── Catalog ──────────────────────────────────────────────

@router.get("/{client_id}/catalog", response_model=CatalogResponse)
def browse_catalog(client_id: str, database: str = Query(None)):
    return _svc.get_catalog(client_id, database)


@router.get("/{client_id}/catalog/columns")
def get_columns(
    client_id: str,
    database: str = Query(...),
    schema: str = Query(...),
    table: str = Query(...),
):
    return _svc.get_table_columns(client_id, database, schema, table)


# ── Models CRUD ──────────────────────────────────────────

@router.get("/{client_id}/models", response_model=List[GoldTableModel])
def list_models(client_id: str):
    return _svc.list_models()


@router.get("/{client_id}/models/{model_id}", response_model=GoldTableModel)
def get_model(client_id: str, model_id: str):
    m = _svc.get_model(model_id)
    if not m:
        raise HTTPException(404, "Model not found")
    return m


@router.post("/{client_id}/models", response_model=GoldTableModel)
def create_model(client_id: str, req: CreateModelRequest):
    return _svc.create_model(req)


@router.put("/{client_id}/models/{model_id}", response_model=GoldTableModel)
def update_model(client_id: str, model_id: str, req: UpdateModelRequest):
    m = _svc.update_model(model_id, req)
    if not m:
        raise HTTPException(404, "Model not found")
    return m


@router.delete("/{client_id}/models/{model_id}")
def delete_model(client_id: str, model_id: str):
    if not _svc.delete_model(model_id):
        raise HTTPException(404, "Model not found")
    return {"status": "deleted", "model_id": model_id}


# ── SQL Generation & Deploy ──────────────────────────────

@router.post("/{client_id}/models/{model_id}/generate-sql", response_model=PreviewSQL)
def generate_sql(client_id: str, model_id: str):
    sql = _svc.generate_sql(model_id)
    if not sql.model_id:
        raise HTTPException(404, "Model not found")
    return sql


@router.post("/{client_id}/models/{model_id}/deploy")
def deploy_model(client_id: str, model_id: str):
    result = _svc.deploy_model(client_id, model_id)
    if not result["success"]:
        raise HTTPException(400, result.get("error", "Deploy failed"))
    return result


# ── ER Diagram & Summary ────────────────────────────────

@router.get("/{client_id}/er-diagram", response_model=ERDiagramData)
def get_er_diagram(client_id: str):
    return _svc.get_er_diagram()


@router.get("/{client_id}/summary", response_model=ModelSummary)
def get_summary(client_id: str):
    return _svc.get_summary()
