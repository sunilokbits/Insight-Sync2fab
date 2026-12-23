"""Validation Cart – reconciliation, checksum, schema compare models."""

from __future__ import annotations

from enum import Enum
from typing import List, Optional

from pydantic import BaseModel, Field


class ValidationStatus(str, Enum):
    PASS = "pass"
    FAIL = "fail"
    WARNING = "warning"
    SKIPPED = "skipped"


class RowCountValidation(BaseModel):
    table_name: str
    source_count: int
    target_count: int
    difference: int = 0
    status: ValidationStatus = ValidationStatus.PASS


class ChecksumValidation(BaseModel):
    table_name: str
    column_name: str
    source_checksum: str
    target_checksum: str
    match: bool = True
    status: ValidationStatus = ValidationStatus.PASS


class SchemaComparisonItem(BaseModel):
    column_name: str
    source_type: str
    target_type: str
    source_nullable: bool
    target_nullable: bool
    type_match: bool = True
    nullable_match: bool = True


class SchemaComparison(BaseModel):
    table_name: str
    columns: List[SchemaComparisonItem] = Field(default_factory=list)
    missing_in_target: List[str] = Field(default_factory=list)
    extra_in_target: List[str] = Field(default_factory=list)
    status: ValidationStatus = ValidationStatus.PASS


class DataQualityRule(BaseModel):
    rule_id: str
    rule_name: str
    table_name: str
    sql_expression: str
    expected_result: str = "true"
    actual_result: Optional[str] = None
    status: ValidationStatus = ValidationStatus.SKIPPED


class ValidationReport(BaseModel):
    client_id: str
    source_id: str
    plan_id: str
    row_counts: List[RowCountValidation] = Field(default_factory=list)
    checksums: List[ChecksumValidation] = Field(default_factory=list)
    schema_comparisons: List[SchemaComparison] = Field(default_factory=list)
    data_quality_rules: List[DataQualityRule] = Field(default_factory=list)
    overall_status: ValidationStatus = ValidationStatus.SKIPPED
    passed: int = 0
    failed: int = 0
    summary: str = ""
