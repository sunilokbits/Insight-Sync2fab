"""Data Migration Cart – metadata-driven job execution models."""

from __future__ import annotations

from enum import Enum
from typing import List, Optional
from datetime import datetime

from pydantic import BaseModel, Field


class JobStatus(str, Enum):
    PENDING = "pending"
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class RunStatus(str, Enum):
    IDLE = "idle"
    RUNNING = "running"
    COMPLETED = "completed"
    PARTIALLY_FAILED = "partially_failed"
    CANCELLED = "cancelled"


class LayerStatus(BaseModel):
    """Progress for a single layer (RAW / BRONZE / SILVER)."""
    layer: str  # "RAW", "BRONZE", "SILVER"
    schema_name: str
    status: JobStatus = JobStatus.PENDING
    rows: int = 0
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    error_message: Optional[str] = None


class JobProgress(BaseModel):
    """Progress tracker for a single table migration job across all layers."""
    job_id: str
    source_schema: str
    source_table: str
    target_table: str
    raw_schema: str = "RAW"
    bronze_schema: str = "BRONZE"
    silver_schema: str = "SILVER"
    load_type: str = "full"
    incremental_column: Optional[str] = None  # e.g. updated_at, id
    primary_key: Optional[str] = None
    pii_columns: List[str] = Field(default_factory=list)  # columns to mask with xxxxxxxxxxxx
    engine: str = "pandas"  # "pandas" or "spark"
    status: JobStatus = JobStatus.PENDING
    rows_total: int = 0
    rows_migrated: int = 0
    layers: List[LayerStatus] = Field(default_factory=list)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    elapsed_seconds: float = 0.0
    error_message: Optional[str] = None
    enabled: bool = True


class MigrationRunRequest(BaseModel):
    job_ids: Optional[List[str]] = None  # None = all enabled jobs


class MigrationRun(BaseModel):
    """A batch run of metadata-driven migration jobs."""
    run_id: str
    client_id: str
    status: RunStatus = RunStatus.IDLE
    jobs: List[JobProgress] = Field(default_factory=list)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    total_rows: int = 0
    migrated_rows: int = 0


class RunProgressResponse(BaseModel):
    run_id: str
    status: RunStatus
    jobs: List[JobProgress]
    total_jobs: int = 0
    completed_jobs: int = 0
    failed_jobs: int = 0
    running_jobs: int = 0
    total_rows: int = 0
    migrated_rows: int = 0
    elapsed_seconds: float = 0.0
