"""Assessment Cart – schema discovery, readiness scoring models."""

from __future__ import annotations

from enum import Enum
from typing import List, Optional

from pydantic import BaseModel, Field


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    BLOCKER = "blocker"


class UnsupportedFeature(BaseModel):
    feature_name: str
    source_object: str
    severity: Severity
    description: str
    recommendation: str


class PIColumnSuggestion(BaseModel):
    """A suggested PI (Personal Information) column with accept/reject status."""
    column_name: str
    reason: str = ""
    accepted: bool = True  # user can reject suggestion


class TableAssessment(BaseModel):
    schema_name: str
    table_name: str
    row_count: int = 0
    size_mb: float = 0.0
    column_count: int = 0
    has_identity: bool = False
    has_computed_columns: bool = False
    has_triggers: bool = False
    has_foreign_keys: bool = False
    has_indexes: bool = False
    index_count: int = 0
    pk_columns: List[str] = Field(default_factory=list)
    suggested_pk_columns: List[str] = Field(default_factory=list)
    incremental_column: Optional[str] = None
    cluster_key_suggestion: List[str] = Field(default_factory=list)
    pi_columns: List[str] = Field(default_factory=list)
    pi_suggestions: List[PIColumnSuggestion] = Field(default_factory=list)
    columns: List[str] = Field(default_factory=list)
    unsupported_types: List[str] = Field(default_factory=list)
    unsupported_features: List[UnsupportedFeature] = Field(default_factory=list)
    readiness: str = "ready"  # ready | needs_review | blocked


class ObjectAssessment(BaseModel):
    object_type: str  # VIEW, PROCEDURE, FUNCTION, TRIGGER, SYNONYM, SEQUENCE, TYPE
    schema_name: str
    object_name: str
    complexity: str = "low"  # low | medium | high
    line_count: int = 0
    issues: List[UnsupportedFeature] = Field(default_factory=list)
    readiness: str = "ready"


class ObjectSummary(BaseModel):
    """Counts per object type."""
    views: int = 0
    procedures: int = 0
    functions: int = 0
    triggers: int = 0
    synonyms: int = 0
    sequences: int = 0
    user_types: int = 0
    # Snowflake-source extras (folded into "Other Objects")
    streams: int = 0
    tasks: int = 0


class AssessmentReport(BaseModel):
    client_id: str
    source_id: str
    total_tables: int = 0
    total_views: int = 0
    total_procedures: int = 0
    total_functions: int = 0
    total_objects: int = 0
    total_rows: int = 0
    total_size_mb: float = 0.0
    object_summary: ObjectSummary = Field(default_factory=ObjectSummary)
    tables: List[TableAssessment] = Field(default_factory=list)
    objects: List[ObjectAssessment] = Field(default_factory=list)
    unsupported_features: List[UnsupportedFeature] = Field(default_factory=list)
    readiness_score: float = Field(0.0, ge=0.0, le=100.0)
    readiness_summary: str = ""
    estimated_migration_hours: Optional[float] = None
