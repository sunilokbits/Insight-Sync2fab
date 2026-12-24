"""Cost & Governance API for the Snowflake → Fabric path.

Fabric-native counterpart to api/cost_governance.py: capacity info,
workspace RBAC (role assignments), and migration-cost optimization
insights derived from Data Movement execution history.
"""

from __future__ import annotations

from typing import List, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.services import fabric_cost_estimator
from app.services.fabric_governance_service import FabricGovernanceService

router = APIRouter()
_svc = FabricGovernanceService()


@router.get("/{client_id}")
def get_report(client_id: str):
    return _svc.get_report(client_id)


@router.get("/{client_id}/capacity")
def get_capacity(client_id: str):
    return _svc.get_capacity_info(client_id)


@router.get("/{client_id}/roles")
def get_role_assignments(client_id: str):
    return _svc.get_role_assignments(client_id)


class AddRoleRequest(BaseModel):
    principal_id: str
    principal_type: str = "User"  # User | Group | ServicePrincipal
    role: str = "Viewer"          # Admin | Member | Contributor | Viewer


@router.post("/{client_id}/roles")
def add_role_assignment(client_id: str, req: AddRoleRequest):
    return _svc.add_role_assignment(client_id, req.principal_id, req.principal_type, req.role)


@router.post("/{client_id}/optimize")
def get_optimization_insights(client_id: str):
    return _svc.get_optimization_insights(client_id)


# ── FinOps cost advisor (works without capacity-admin access) ──
@router.get("/{client_id}/estimate/inventory")
def get_estimate_inventory(client_id: str, source_id: Optional[str] = None,
                           source_type: Optional[str] = None, include_all: bool = False):
    return _svc.estimate_inventory(client_id, source_id=source_id, source_type=source_type,
                                   include_all=include_all)


@router.get("/{client_id}/estimate/sources")
def get_estimate_sources(client_id: str):
    return {"sources": _svc.estimate_sources(client_id)}


class EstimateRequest(BaseModel):
    tables: List[dict] = Field(default_factory=list)
    settings: dict = Field(default_factory=dict)
    known_sku: Optional[str] = None


@router.post("/{client_id}/estimate")
def estimate_cost(client_id: str, req: EstimateRequest):
    try:
        return _svc.estimate_cost(client_id, req.tables, req.settings, req.known_sku)
    except fabric_cost_estimator.EstimateError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
