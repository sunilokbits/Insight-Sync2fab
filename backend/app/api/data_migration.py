"""Data Migration Cart API – metadata-driven job execution & progress."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from app.models.data_migration_model import (
    MigrationRun,
    MigrationRunRequest,
    RunProgressResponse,
    JobProgress,
)
from app.services.data_migration_service import DataMigrationService

router = APIRouter()
_svc = DataMigrationService()


@router.get("/{client_id}/jobs", response_model=list[JobProgress])
def get_jobs(client_id: str):
    """Return all metadata-driven jobs from settings."""
    return _svc.get_jobs(client_id)


@router.post("/{client_id}/run", response_model=MigrationRun)
def start_run(client_id: str, req: MigrationRunRequest):
    """Start a migration run for all (or selected) metadata jobs."""
    try:
        return _svc.start_run(client_id, req.job_ids)
    except ValueError as e:
        raise HTTPException(400, str(e))


@router.get("/{client_id}/run/{run_id}/progress", response_model=RunProgressResponse)
def get_progress(client_id: str, run_id: str):
    prog = _svc.get_progress(run_id)
    if not prog:
        raise HTTPException(404, "Run not found")
    return prog


@router.post("/{client_id}/run/{run_id}/cancel")
def cancel_run(client_id: str, run_id: str):
    return _svc.cancel_run(run_id)


@router.get("/{client_id}/runs", response_model=list[MigrationRun])
def list_runs(client_id: str):
    return _svc.list_runs(client_id)


@router.get("/{client_id}/watermarks")
def get_watermarks(client_id: str):
    """Return all incremental watermark records from METACONFIGDB."""
    try:
        return _svc.get_watermarks(client_id)
    except Exception as e:
        raise HTTPException(500, str(e))
