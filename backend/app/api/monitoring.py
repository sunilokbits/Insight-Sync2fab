"""Monitoring Cart API – dashboard, jobs, Snowflake activity, alerts, health."""

from __future__ import annotations

from fastapi import APIRouter
from app.models.monitoring_model import AlertConfig, JobLogEntry
from app.services.monitoring_service import MonitoringService
from typing import List, Optional

router = APIRouter()
_svc = MonitoringService()


@router.get("/{client_id}/dashboard")
def get_dashboard(client_id: str):
    return _svc.get_dashboard(client_id)


@router.get("/{client_id}/jobs")
def get_jobs(client_id: str):
    """Get migration jobs from in-memory runs."""
    return _svc._get_active_jobs(client_id)


@router.get("/{client_id}/activity")
def get_snowflake_activity(client_id: str, hours: int = 24):
    """Get recent Snowflake query activity, user sessions, warehouse status."""
    return _svc.get_snowflake_activity(client_id, hours)


@router.get("/{client_id}/migration-history")
def get_migration_history(client_id: str, limit: int = 50):
    """Get migration records from Snowflake MIGRATION_METADATA table."""
    return _svc.get_migration_history(client_id, limit)


@router.get("/{client_id}/health")
def get_system_health(client_id: str):
    """Check system connectivity and health indicators."""
    return _svc.get_system_health(client_id)


@router.get("/{client_id}/logs", response_model=List[JobLogEntry])
def get_logs(
    client_id: str,
    plan_id: Optional[str] = None,
    level: Optional[str] = None,
    limit: int = 100,
):
    return _svc.get_logs(client_id, plan_id=plan_id, level=level, limit=limit)


@router.put("/{client_id}/alerts", response_model=AlertConfig)
def update_alert_config(client_id: str, config: AlertConfig):
    return _svc.update_alert_config(client_id, config)


@router.get("/{client_id}/alerts")
def get_alert_config(client_id: str):
    cfg = _svc.get_alert_config(client_id)
    if cfg:
        return cfg
    return {"message": "No alert config saved"}


@router.post("/{client_id}/alerts/test")
def test_alert(client_id: str):
    return _svc.send_test_alert(client_id)
