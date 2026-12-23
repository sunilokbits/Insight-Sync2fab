"""Cost & Governance Cart – usage, RBAC, optimization models."""

from __future__ import annotations

from typing import List, Optional
from datetime import datetime

from pydantic import BaseModel, Field


class WarehouseUsage(BaseModel):
    warehouse_name: str
    credits_used: float = 0.0
    query_count: int = 0
    avg_execution_time_ms: float = 0.0
    period_start: Optional[datetime] = None
    period_end: Optional[datetime] = None


class CreditUsageSummary(BaseModel):
    client_id: str
    total_credits: float = 0.0
    compute_credits: float = 0.0
    storage_credits: float = 0.0
    data_transfer_credits: float = 0.0
    warehouse_breakdown: List[WarehouseUsage] = Field(default_factory=list)
    period_start: Optional[datetime] = None
    period_end: Optional[datetime] = None


class RBACPolicy(BaseModel):
    role_name: str
    granted_to: List[str] = Field(default_factory=list)
    privileges: List[str] = Field(default_factory=list)
    database_scope: Optional[str] = None
    schema_scope: Optional[str] = None


class CostOptimizationInsight(BaseModel):
    category: str  # warehouse_sizing | auto_suspend | query_optimization
    severity: str  # info | warning | critical
    title: str
    description: str
    estimated_savings_credits: float = 0.0
    recommendation: str


class GovernanceReport(BaseModel):
    client_id: str
    credit_usage: CreditUsageSummary
    rbac_policies: List[RBACPolicy] = Field(default_factory=list)
    optimization_insights: List[CostOptimizationInsight] = Field(default_factory=list)
    compliance_score: float = Field(0.0, ge=0.0, le=100.0)
