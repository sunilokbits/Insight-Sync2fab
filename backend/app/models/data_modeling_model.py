"""Data Modeling Cart – models for Gold-layer table design & ER diagrams."""

from __future__ import annotations

from enum import Enum
from typing import Optional, List, Dict
from datetime import datetime

from pydantic import BaseModel, Field


class DataType(str, Enum):
    VARCHAR = "VARCHAR"
    NUMBER = "NUMBER"
    INTEGER = "INTEGER"
    BIGINT = "BIGINT"
    FLOAT = "FLOAT"
    DOUBLE = "DOUBLE"
    DECIMAL = "DECIMAL"
    BOOLEAN = "BOOLEAN"
    DATE = "DATE"
    TIMESTAMP = "TIMESTAMP"
    TIMESTAMP_NTZ = "TIMESTAMP_NTZ"
    TIMESTAMP_TZ = "TIMESTAMP_TZ"
    VARIANT = "VARIANT"
    OBJECT = "OBJECT"
    ARRAY = "ARRAY"


class JoinType(str, Enum):
    INNER = "INNER"
    LEFT = "LEFT"
    RIGHT = "RIGHT"
    FULL = "FULL"
    CROSS = "CROSS"


class AggregationType(str, Enum):
    SUM = "SUM"
    AVG = "AVG"
    COUNT = "COUNT"
    MIN = "MIN"
    MAX = "MAX"
    COUNT_DISTINCT = "COUNT_DISTINCT"
    LISTAGG = "LISTAGG"


class ModelType(str, Enum):
    FACT = "fact"
    DIMENSION = "dimension"
    AGGREGATE = "aggregate"
    VIEW = "view"
    MATERIALIZED_VIEW = "materialized_view"


# ── Column Definition ────────────────────────────────────

class ColumnDef(BaseModel):
    name: str
    data_type: str = "VARCHAR"
    precision: Optional[int] = None
    scale: Optional[int] = None
    nullable: bool = True
    is_primary_key: bool = False
    is_foreign_key: bool = False
    fk_references: Optional[str] = None  # "schema.table.column"
    fk_cardinality: Optional[str] = None  # many-to-one (default), one-to-one, many-to-many
    default_value: Optional[str] = None
    description: str = ""
    source_expression: Optional[str] = None  # SQL expression for derived columns
    aggregation: Optional[str] = None
    is_unique: bool = False                   # UNIQUE constraint (NOT ENFORCED in Fabric; verified by a test)
    check_constraint: Optional[str] = None    # boolean expression, e.g. "[QUANTITY] >= 0" (verified by a test)


# ── Relationship / Join Definition ───────────────────────

class RelationshipDef(BaseModel):
    relationship_id: str = ""
    name: str = ""
    from_table: str  # "schema.table"
    from_column: str
    to_table: str
    to_column: str
    join_type: JoinType = JoinType.INNER
    cardinality: str = "many-to-one"  # one-to-one, one-to-many, many-to-one, many-to-many


# ── Gold Table Model ─────────────────────────────────────

class GoldTableModel(BaseModel):
    model_id: str = ""
    name: str
    schema_name: str = "GOLD"
    database_name: str = ""
    model_type: ModelType = ModelType.FACT
    description: str = ""
    source_tables: List[str] = Field(default_factory=list)  # ["SILVER.table1", "SILVER.table2"]
    columns: List[ColumnDef] = Field(default_factory=list)
    relationships: List[RelationshipDef] = Field(default_factory=list)
    filter_conditions: List[str] = Field(default_factory=list)  # WHERE clauses
    group_by_columns: List[str] = Field(default_factory=list)
    order_by_columns: List[str] = Field(default_factory=list)
    tags: Dict[str, str] = Field(default_factory=dict)
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    is_deployed: bool = False
    generated_ddl: Optional[str] = None
    generated_dml: Optional[str] = None


# ── Requests / Responses ─────────────────────────────────

class CreateModelRequest(BaseModel):
    name: str
    schema_name: str = "GOLD"
    model_type: ModelType = ModelType.FACT
    description: str = ""
    source_tables: List[str] = Field(default_factory=list)
    columns: List[ColumnDef] = Field(default_factory=list)
    relationships: List[RelationshipDef] = Field(default_factory=list)
    filter_conditions: List[str] = Field(default_factory=list)
    group_by_columns: List[str] = Field(default_factory=list)
    tags: Dict[str, str] = Field(default_factory=dict)


class UpdateModelRequest(BaseModel):
    name: Optional[str] = None
    schema_name: Optional[str] = None
    model_type: Optional[ModelType] = None
    description: Optional[str] = None
    source_tables: Optional[List[str]] = None
    columns: Optional[List[ColumnDef]] = None
    relationships: Optional[List[RelationshipDef]] = None
    filter_conditions: Optional[List[str]] = None
    group_by_columns: Optional[List[str]] = None
    tags: Optional[Dict[str, str]] = None


class CatalogTable(BaseModel):
    database: str
    schema_name: str
    table_name: str
    columns: List[Dict] = Field(default_factory=list)
    row_count: Optional[int] = None


class CatalogResponse(BaseModel):
    databases: List[str] = Field(default_factory=list)
    tables: List[CatalogTable] = Field(default_factory=list)


class ERDiagramData(BaseModel):
    tables: List[Dict] = Field(default_factory=list)
    relationships: List[Dict] = Field(default_factory=list)


class PreviewSQL(BaseModel):
    ddl: str = ""
    dml: str = ""
    model_id: str = ""


class ModelSummary(BaseModel):
    total_models: int = 0
    fact_tables: int = 0
    dimensions: int = 0
    aggregates: int = 0
    views: int = 0
    deployed: int = 0
    not_deployed: int = 0


# ── Test Cases (data-quality assertions for Gold models) ─

class TestRuleType(str, Enum):
    ROW_COUNT = "row_count"                        # table has >= expected_value rows
    NOT_NULL = "not_null"                           # column has zero NULLs
    UNIQUE = "unique"                               # column has no duplicate values
    REFERENTIAL_INTEGRITY = "referential_integrity"  # column values all exist in a reference table.column
    CUSTOM_SQL = "custom_sql"                       # boolean SQL expression must evaluate to 0 failing rows


class TestCaseStatus(str, Enum):
    NOT_RUN = "not_run"
    PASS = "pass"
    FAIL = "fail"
    ERROR = "error"


class TestCase(BaseModel):
    test_id: str = ""
    model_id: str
    name: str
    rule_type: TestRuleType = TestRuleType.ROW_COUNT
    column_name: Optional[str] = None
    expected_value: Optional[str] = None       # min row count for ROW_COUNT
    ref_table: Optional[str] = None            # "schema.table" for REFERENTIAL_INTEGRITY
    ref_column: Optional[str] = None
    sql_expression: Optional[str] = None       # for CUSTOM_SQL — SQL selecting failing rows
    status: TestCaseStatus = TestCaseStatus.NOT_RUN
    actual_result: Optional[str] = None
    message: str = ""
    last_run_at: Optional[str] = None
    created_at: Optional[str] = None


class CreateTestCaseRequest(BaseModel):
    model_id: str
    name: str
    rule_type: TestRuleType = TestRuleType.ROW_COUNT
    column_name: Optional[str] = None
    expected_value: Optional[str] = None
    ref_table: Optional[str] = None
    ref_column: Optional[str] = None
    sql_expression: Optional[str] = None

