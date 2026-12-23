"""Conversion Cart – DDL conversion, type mapping, override models."""

from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field


class DataTypeMapping(BaseModel):
    source_type: str
    target_type: str
    source_precision: Optional[int] = None
    source_scale: Optional[int] = None
    notes: str = ""


class ColumnConversion(BaseModel):
    source_column: str
    source_data_type: str
    target_column: str
    target_data_type: str
    is_override: bool = False
    override_reason: str = ""


class TableConversion(BaseModel):
    source_schema: str
    source_table: str
    target_database: str
    target_schema: str
    target_table: str
    columns: List[ColumnConversion] = Field(default_factory=list)
    snowflake_ddl: str = ""
    has_clustering_key: bool = False
    clustering_columns: List[str] = Field(default_factory=list)


class ObjectConversion(BaseModel):
    object_type: str  # VIEW | PROCEDURE | FUNCTION | TRIGGER | SEQUENCE
    source_schema: str
    source_name: str
    source_ddl: str
    target_ddl: str
    conversion_status: str = "auto"  # auto | needs_review | manual | skipped
    manual_override: Optional[str] = None
    notes: str = ""
    warnings: List[str] = Field(default_factory=list)


class ConversionWarning(BaseModel):
    """A warning or issue flagged during conversion."""
    severity: str = "warning"  # info | warning | error
    object_type: str = ""
    object_name: str = ""
    message: str = ""
    suggestion: str = ""


class ConversionReport(BaseModel):
    client_id: str
    source_id: str
    tables: List[TableConversion] = Field(default_factory=list)
    objects: List[ObjectConversion] = Field(default_factory=list)
    type_mappings: List[DataTypeMapping] = Field(default_factory=list)
    warnings: List[ConversionWarning] = Field(default_factory=list)
    auto_converted: int = 0
    needs_review: int = 0
    skipped: int = 0
    # Summary counts
    tables_converted: int = 0
    views_converted: int = 0
    procedures_converted: int = 0
    functions_converted: int = 0
    triggers_converted: int = 0
    sequences_converted: int = 0


class ConversionOverride(BaseModel):
    """Manual override submitted from UI."""

    client_id: str
    source_id: str
    object_type: str
    source_schema: str
    source_name: str
    target_ddl: str
    reason: str = ""


class DeployRequest(BaseModel):
    """Request to deploy converted DDL to Snowflake."""
    object_types: List[str] = Field(default_factory=list)  # empty = all
    objects: List[str] = Field(default_factory=list)  # specific object names, empty = all


class DeployResult(BaseModel):
    """Result of DDL deployment to Snowflake."""
    total: int = 0
    succeeded: int = 0


# ── Snowflake → Fabric SQL object conversion (views/procedures/functions) ──
# Distinct from the SQL Server → Snowflake conversion above; used by the
# "ConvertSqltoFabric" tab on the Snowflake → Fabric path's Conversion cart.

class FabricSqlObjectRef(BaseModel):
    object_type: str  # view | procedure | function
    schema_name: str
    name: str
    signature: Optional[str] = None  # required for procedure/function GET_DDL lookup


class FabricSqlConvertRequest(BaseModel):
    database: str
    objects: List[FabricSqlObjectRef] = Field(default_factory=list)


class FabricSqlDeployRequest(BaseModel):
    object_type: str  # view | procedure
    schema_name: str
    name: str
    ddl: str


class FabricSqlConversionReport(BaseModel):
    client_id: str
    database: str
    objects: List[ObjectConversion] = Field(default_factory=list)
    views_converted: int = 0
    procedures_converted: int = 0
    functions_converted: int = 0
    auto_converted: int = 0
    needs_review: int = 0
    manual: int = 0
    failed: int = 0
    results: List[dict] = Field(default_factory=list)
