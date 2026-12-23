"""Data Modeling API for the Snowflake → Fabric path.

Fabric-native counterpart to api/data_modeling.py: browse the Silver
Lakehouse catalog, design Gold-layer models, generate T-SQL, and deploy
to the Fabric Gold Warehouse.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query
from typing import List

from app.models.data_modeling_model import (
    CreateModelRequest, UpdateModelRequest, GoldTableModel,
    CatalogResponse, ERDiagramData, PreviewSQL, ModelSummary,
    CreateTestCaseRequest, TestCase,
)
from app.services.fabric_data_modeling_service import FabricDataModelingService

router = APIRouter()
_svc = FabricDataModelingService()


@router.get("/{client_id}/catalog", response_model=CatalogResponse)
def browse_catalog(client_id: str):
    return _svc.get_catalog(client_id)


@router.get("/{client_id}/catalog/columns")
def get_columns(client_id: str, table: str = Query(...)):
    return _svc.get_table_columns(client_id, table)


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


@router.get("/{client_id}/er-diagram", response_model=ERDiagramData)
def get_er_diagram(client_id: str):
    return _svc.get_er_diagram()


@router.get("/{client_id}/summary", response_model=ModelSummary)
def get_summary(client_id: str):
    return _svc.get_summary()


# ── Test Cases ─────────────────────────────────────────────

@router.get("/{client_id}/test-cases", response_model=List[TestCase])
def list_test_cases(client_id: str, model_id: str = Query(None)):
    return _svc.list_test_cases(model_id)


@router.post("/{client_id}/test-cases", response_model=TestCase)
def create_test_case(client_id: str, req: CreateTestCaseRequest):
    return _svc.create_test_case(req)


@router.delete("/{client_id}/test-cases/{test_id}")
def delete_test_case(client_id: str, test_id: str):
    if not _svc.delete_test_case(test_id):
        raise HTTPException(404, "Test case not found")
    return {"status": "deleted", "test_id": test_id}


@router.post("/{client_id}/test-cases/{test_id}/run", response_model=TestCase)
def run_test_case(client_id: str, test_id: str):
    try:
        return _svc.run_test_case(client_id, test_id)
    except ValueError as exc:
        raise HTTPException(404, str(exc))
