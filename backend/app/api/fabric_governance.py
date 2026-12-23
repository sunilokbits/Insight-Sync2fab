"""Cost & Governance API for the Snowflake → Fabric path.

Fabric-native counterpart to api/cost_governance.py: capacity info,
workspace RBAC (role assignments), and migration-cost optimization
insights derived from Data Movement execution history.
"""

from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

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
