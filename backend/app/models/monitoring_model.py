"""Monitoring Cart – job dashboard, logs, alerts models."""

from __future__ import annotations

from enum import Enum
from typing import List, Optional
from datetime import datetime

from pydantic import BaseModel, Field


class LogLevel(str, Enum):
    DEBUG = "debug"
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class AlertChannel(str, Enum):
    EMAIL = "email"
    TEAMS = "teams"
    BOTH = "both"


class JobLogEntry(BaseModel):
    timestamp: datetime
    level: LogLevel
    source: str  # module / cart name
    message: str
    task_id: Optional[str] = None
    details: Optional[dict] = None


class JobSummary(BaseModel):
    plan_id: str
    client_id: str
    source_id: str
    status: str
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    total_tasks: int = 0
    completed_tasks: int = 0
    failed_tasks: int = 0
    duration_seconds: float = 0.0


class AlertConfig(BaseModel):
    client_id: str
    channel: AlertChannel = AlertChannel.EMAIL
    recipients: List[str] = Field(default_factory=list)
    on_failure: bool = True
    on_completion: bool = True
    on_warning: bool = False


class AuditEntry(BaseModel):
    timestamp: datetime
    client_id: str
    user: str
    action: str
    module: str
    details: dict = Field(default_factory=dict)


class MonitoringDashboard(BaseModel):
    active_jobs: List[JobSummary] = Field(default_factory=list)
    recent_logs: List[JobLogEntry] = Field(default_factory=list)
    alerts_config: List[AlertConfig] = Field(default_factory=list)
    audit_trail: List[AuditEntry] = Field(default_factory=list)
