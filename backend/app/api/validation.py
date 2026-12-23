"""Validation Cart API – reconciliation, checksum, schema compare."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from app.models.validation_model import ValidationReport, DataQualityRule
from app.services.validation_service import ValidationService
from typing import List, Optional

router = APIRouter()
_svc = ValidationService()


class ValidationRunRequest(BaseModel):
    validation_type: str = "full"
    sample_percent: int = 100


class CreatePlanRequest(BaseModel):
    plan_id: Optional[str] = None
    source: str = "Manual"
    tables: List[dict] = []


@router.get("/{client_id}/plans")
def list_plans(
    client_id: str,
    date_from: Optional[str] = Query(None, description="From date YYYY-MM-DD"),
    date_to: Optional[str] = Query(None, description="To date YYYY-MM-DD"),
):
    """Return all plan/run IDs from Snowflake + in-memory migration runs."""
    return _svc.list_plans(client_id, date_from=date_from, date_to=date_to)


@router.post("/{client_id}/plans")
def create_plan(client_id: str, req: CreatePlanRequest):
    """Create a validation plan and persist to Snowflake."""
    return _svc.create_plan(client_id, req.plan_id, req.source, req.tables)


@router.post("/{client_id}/sync-plans")
def sync_plans(client_id: str):
    """Sync in-memory Data Migration runs to Snowflake for persistence."""
    _svc.sync_plans_to_snowflake(client_id)
    from app.services.data_migration_service import _runs
    count = sum(1 for r in _runs.values() if r.client_id == client_id)
    return {"status": "synced", "synced": count}


@router.get("/{client_id}/results")
def list_results(
    client_id: str,
    date_from: Optional[str] = Query(None, description="From date YYYY-MM-DD"),
    date_to: Optional[str] = Query(None, description="To date YYYY-MM-DD"),
):
    """Get validation run history from Snowflake."""
    return _svc.list_results(client_id, date_from=date_from, date_to=date_to)


@router.get("/{client_id}/results/{result_id}")
def get_result_detail(client_id: str, result_id: str):
    """Get full validation result from Snowflake."""
    detail = _svc.get_result_detail(client_id, result_id)
    if not detail:
        raise HTTPException(404, "Validation result not found")
    return detail


@router.post("/{client_id}/{source_id}/{plan_id}/run", response_model=ValidationReport)
def run_validation(client_id: str, source_id: str, plan_id: str, req: ValidationRunRequest):
    try:
        return _svc.run_validation(
            client_id, source_id, plan_id,
            validation_type=req.validation_type,
            sample_percent=req.sample_percent,
        )
    except ValueError as e:
        raise HTTPException(400, str(e))


@router.get("/{client_id}/{source_id}/{plan_id}", response_model=ValidationReport)
def get_validation(client_id: str, source_id: str, plan_id: str):
    report = _svc.get_report(client_id, source_id, plan_id)
    if not report:
        raise HTTPException(404, "Validation report not found")
    return report


@router.post("/{client_id}/data-quality-rules")
def add_data_quality_rules(client_id: str, rules: List[DataQualityRule]):
    return _svc.save_rules(client_id, rules)
