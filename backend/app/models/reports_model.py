"""Reports Cart – models for migration status reports."""

from __future__ import annotations

from typing import List, Optional
from datetime import datetime
from pydantic import BaseModel, Field


class ReportFilter(BaseModel):
    from_date: Optional[str] = None   # ISO date string  YYYY-MM-DD
    to_date: Optional[str] = None
    status: Optional[str] = None      # RUNNING / COMPLETED / FAILED
    source_schema: Optional[str] = None
    source_table: Optional[str] = None


class MigrationMetaRow(BaseModel):
    """One row from METACONFIGDB.MIGRATION_METADATA.MIGRATION_METADATA."""
    id: Optional[int] = None
    run_id: str = ""
    job_id: str = ""
    source_schema: str = ""
    source_table: str = ""
    target_db: str = ""
    target_table: str = ""
    layer: str = ""
    status: str = ""
    row_count: int = 0
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    message: str = ""
    created_at: Optional[datetime] = None


class ScheduleHistoryRow(BaseModel):
    """One row from METACONFIGDB.MIGRATION_METADATA.SCHEDULE_HISTORY."""
    history_id: str = ""
    schedule_id: str = ""
    schedule_name: str = ""
    run_id: str = ""
    outcome: str = ""
    triggered_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    elapsed_seconds: float = 0.0
    total_rows: int = 0
    migrated_rows: int = 0
    jobs_total: int = 0
    jobs_succeeded: int = 0
    jobs_failed: int = 0
    error_summary: str = ""


class ReportSummary(BaseModel):
    """Aggregated KPIs for the filtered date range."""
    total_jobs: int = 0
    completed: int = 0
    failed: int = 0
    running: int = 0
    total_rows_migrated: int = 0
    avg_elapsed_seconds: float = 0.0
    unique_tables: int = 0
    unique_runs: int = 0
    success_rate: float = 0.0   # 0-100%


class ReportData(BaseModel):
    """Full report payload returned by the API."""
    summary: ReportSummary = Field(default_factory=ReportSummary)
    migration_rows: List[MigrationMetaRow] = Field(default_factory=list)
    schedule_rows: List[ScheduleHistoryRow] = Field(default_factory=list)
    status_distribution: dict = Field(default_factory=dict)       # status -> count
    layer_distribution: dict = Field(default_factory=dict)         # layer -> count
    daily_trend: List[dict] = Field(default_factory=list)          # [{date, completed, failed, rows}]
    table_summary: List[dict] = Field(default_factory=list)        # [{table, runs, rows, last_status}]
