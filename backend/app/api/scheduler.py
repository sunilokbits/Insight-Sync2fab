"""Job Scheduler Cart API – create, manage, trigger, and track scheduled
migration jobs.  All schedule data is persisted in Snowflake."""

from __future__ import annotations

from typing import Optional
from fastapi import APIRouter, HTTPException, Query
from app.models.scheduler_model import (
    CreateScheduleRequest,
    UpdateScheduleRequest,
    ScheduleConfig,
    ScheduledRunHistory,
)
from app.services.scheduler_service import SchedulerService

router = APIRouter()
_svc = SchedulerService()


@router.get("/{client_id}/schedules", response_model=list[ScheduleConfig])
def list_schedules(
    client_id: str,
    from_date: Optional[str] = Query(None, description="Filter schedules created from this date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, description="Filter schedules created up to this date (YYYY-MM-DD)"),
):
    """Return all configured schedules (from Snowflake DB), with optional date filtering."""
    return _svc.list_schedules(client_id, from_date=from_date, to_date=to_date)


@router.get("/{client_id}/schedules/{schedule_id}", response_model=ScheduleConfig)
def get_schedule(client_id: str, schedule_id: str):
    sched = _svc.get_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.post("/{client_id}/schedules", response_model=ScheduleConfig)
def create_schedule(client_id: str, req: CreateScheduleRequest):
    return _svc.create_schedule(client_id, req)


@router.put("/{client_id}/schedules/{schedule_id}", response_model=ScheduleConfig)
def update_schedule(client_id: str, schedule_id: str, req: UpdateScheduleRequest):
    sched = _svc.update_schedule(client_id, schedule_id, req)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.delete("/{client_id}/schedules/{schedule_id}")
def delete_schedule(client_id: str, schedule_id: str):
    if not _svc.delete_schedule(client_id, schedule_id):
        raise HTTPException(404, "Schedule not found")
    return {"status": "deleted", "schedule_id": schedule_id}


@router.post("/{client_id}/schedules/{schedule_id}/pause", response_model=ScheduleConfig)
def pause_schedule(client_id: str, schedule_id: str):
    sched = _svc.pause_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.post("/{client_id}/schedules/{schedule_id}/resume", response_model=ScheduleConfig)
def resume_schedule(client_id: str, schedule_id: str):
    sched = _svc.resume_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched


@router.post("/{client_id}/schedules/{schedule_id}/trigger", response_model=ScheduledRunHistory)
def trigger_schedule(client_id: str, schedule_id: str):
    """Manually trigger a scheduled job to run now."""
    h = _svc.trigger_now(client_id, schedule_id)
    if not h:
        raise HTTPException(404, "Schedule not found")
    return h


@router.get("/{client_id}/schedules/{schedule_id}/history", response_model=list[ScheduledRunHistory])
def get_schedule_history(client_id: str, schedule_id: str):
    sched = _svc.get_schedule(client_id, schedule_id)
    if not sched:
        raise HTTPException(404, "Schedule not found")
    return sched.history


@router.get("/{client_id}/history", response_model=list[ScheduledRunHistory])
def get_all_history(
    client_id: str,
    from_date: Optional[str] = Query(None, description="Filter runs from this date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, description="Filter runs up to this date (YYYY-MM-DD)"),
):
    """Return all run history across all schedules (from Snowflake), with optional date filtering."""
    return _svc.load_history_from_snowflake(client_id, from_date=from_date, to_date=to_date)


@router.get("/{client_id}/available-jobs")
def get_available_jobs(client_id: str):
    """Return available table jobs from metadata config for dropdown selection."""
    return _svc.get_available_jobs(client_id)
