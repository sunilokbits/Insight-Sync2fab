"""Job Scheduler API for the Snowflake → Fabric path.

Schedules Data Movement runs (Bronze + Silver) — the Fabric-native
counterpart to api/scheduler.py, which is hardwired to the Snowflake-only
DataMigrationService.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from app.services.fabric_scheduler_service import FabricSchedulerService

router = APIRouter()
_svc = FabricSchedulerService()


@router.get("/{client_id}/schedules")
def list_schedules(client_id: str):
    return _svc.list_schedules(client_id)


@router.get("/{client_id}/schedules/{schedule_id}")
def get_schedule(client_id: str, schedule_id: str):
    sched = _svc.get_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.post("/{client_id}/schedules")
def create_schedule(client_id: str, payload: dict):
    return _svc.create_schedule(client_id, payload)


@router.put("/{client_id}/schedules/{schedule_id}")
def update_schedule(client_id: str, schedule_id: str, payload: dict):
    sched = _svc.update_schedule(client_id, schedule_id, payload)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.delete("/{client_id}/schedules/{schedule_id}")
def delete_schedule(client_id: str, schedule_id: str):
    if not _svc.delete_schedule(client_id, schedule_id):
        raise HTTPException(404, "Schedule not found")
    return {"status": "deleted", "schedule_id": schedule_id}


@router.post("/{client_id}/schedules/{schedule_id}/pause")
def pause_schedule(client_id: str, schedule_id: str):
    sched = _svc.pause_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.post("/{client_id}/schedules/{schedule_id}/resume")
def resume_schedule(client_id: str, schedule_id: str):
    sched = _svc.resume_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.post("/{client_id}/schedules/{schedule_id}/trigger")
def trigger_schedule(client_id: str, schedule_id: str):
    result = _svc.trigger_now(client_id, schedule_id)
    if result is None:
        raise HTTPException(404, "Schedule not found")
    return result


@router.get("/{client_id}/schedules/{schedule_id}/history")
def schedule_history(
    client_id: str, schedule_id: str,
    from_date: Optional[str] = Query(None, description="Filter runs from this date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, description="Filter runs up to this date (YYYY-MM-DD)"),
    limit: int = Query(20, ge=1, le=200, description="Max number of records to return (latest first)"),
):
    hist = _svc.get_schedule_history(client_id, schedule_id, from_date=from_date, to_date=to_date, limit=limit)
    if hist is None:
        raise HTTPException(404, "Schedule not found")
    return hist
