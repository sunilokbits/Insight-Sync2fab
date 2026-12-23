"""Job Scheduler Cart – schedule, track, and manage migration job runs."""

from __future__ import annotations

from enum import Enum
from typing import List, Optional
from datetime import datetime

from pydantic import BaseModel, Field


class ScheduleFrequency(str, Enum):
    ONCE = "once"
    EVERY_5_MIN = "every_5_min"
    EVERY_15_MIN = "every_15_min"
    EVERY_30_MIN = "every_30_min"
    HOURLY = "hourly"
    EVERY_6_HOURS = "every_6_hours"
    EVERY_12_HOURS = "every_12_hours"
    DAILY = "daily"
    WEEKLY = "weekly"
    MONTHLY = "monthly"
    CRON = "cron"


class ScheduleStatus(str, Enum):
    ACTIVE = "active"
    PAUSED = "paused"
    DISABLED = "disabled"
    EXPIRED = "expired"


class RunOutcome(str, Enum):
    SUCCESS = "success"
    PARTIAL = "partial"
    FAILED = "failed"
    CANCELLED = "cancelled"
    RUNNING = "running"
    PENDING = "pending"


class ScheduledRunHistory(BaseModel):
    """One historical or active execution of a scheduled job."""
    history_id: str
    schedule_id: str
    run_id: Optional[str] = None          # links to MigrationRun.run_id
    outcome: RunOutcome = RunOutcome.PENDING
    triggered_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    elapsed_seconds: float = 0.0
    total_rows: int = 0
    migrated_rows: int = 0
    jobs_total: int = 0
    jobs_succeeded: int = 0
    jobs_failed: int = 0
    error_summary: Optional[str] = None


class ScheduleConfig(BaseModel):
    """A single scheduled migration job definition."""
    schedule_id: str
    name: str = ""
    description: str = ""

    # What to run — list of table job identifiers from metadata
    job_ids: List[str] = Field(default_factory=list)       # specific job IDs
    source_schema_filter: Optional[str] = None             # or filter by schema
    source_table_filter: Optional[str] = None              # or filter by table pattern

    # When to run
    frequency: ScheduleFrequency = ScheduleFrequency.DAILY
    cron_expression: Optional[str] = None                  # only for CRON
    start_date: Optional[str] = None                       # ISO date string
    end_date: Optional[str] = None                         # optional expiry
    preferred_time: str = "02:00"                          # HH:MM

    # Behaviour
    status: ScheduleStatus = ScheduleStatus.ACTIVE
    max_retries: int = 0
    retry_delay_minutes: int = 5
    notify_on_failure: bool = True
    notify_on_success: bool = False
    notification_email: Optional[str] = None

    # Tracking
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    last_run_at: Optional[datetime] = None
    next_run_at: Optional[datetime] = None
    total_runs: int = 0
    total_successes: int = 0
    total_failures: int = 0

    history: List[ScheduledRunHistory] = Field(default_factory=list)


class CreateScheduleRequest(BaseModel):
    name: str
    description: str = ""
    job_ids: List[str] = Field(default_factory=list)
    source_schema_filter: Optional[str] = None
    source_table_filter: Optional[str] = None
    frequency: ScheduleFrequency = ScheduleFrequency.DAILY
    cron_expression: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    preferred_time: str = "02:00"
    max_retries: int = 0
    retry_delay_minutes: int = 5
    notify_on_failure: bool = True
    notify_on_success: bool = False
    notification_email: Optional[str] = None


class UpdateScheduleRequest(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    job_ids: Optional[List[str]] = None
    source_schema_filter: Optional[str] = None
    source_table_filter: Optional[str] = None
    frequency: Optional[ScheduleFrequency] = None
    cron_expression: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    preferred_time: Optional[str] = None
    status: Optional[ScheduleStatus] = None
    max_retries: Optional[int] = None
    retry_delay_minutes: Optional[int] = None
    notify_on_failure: Optional[bool] = None
    notify_on_success: Optional[bool] = None
    notification_email: Optional[str] = None
