"""Cost & Governance Cart API – usage, RBAC, optimization."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional
from app.services.cost_governance_service import CostGovernanceService

router = APIRouter()
_svc = CostGovernanceService()


class CreateRoleRequest(BaseModel):
    role_name: str
    comment: Optional[str] = ""


@router.get("/{client_id}")
def get_governance_report(client_id: str):
    return _svc.get_report(client_id)


@router.get("/{client_id}/credits")
def get_credit_usage(client_id: str, days: int = 30):
    return _svc.get_credit_usage(client_id, days)


@router.get("/{client_id}/roles")
def get_roles(client_id: str):
    return _svc.get_roles(client_id)


@router.get("/{client_id}/roles/{role_name}/grants")
def get_role_grants(client_id: str, role_name: str):
    return _svc.get_role_grants(client_id, role_name)


@router.post("/{client_id}/roles")
def create_role(client_id: str, req: CreateRoleRequest):
    try:
        return _svc.create_role(client_id, req.role_name, req.comment or "")
    except ValueError as e:
        raise HTTPException(400, str(e))


@router.post("/{client_id}/optimize")
def get_optimization_insights(client_id: str):
    return _svc.get_optimization_insights(client_id)
