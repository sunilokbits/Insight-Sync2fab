"""Source Cart – source database connection & selection models."""

from __future__ import annotations

from enum import Enum
from typing import Optional, List

from pydantic import BaseModel, Field


class SourceType(str, Enum):
    SQL_SERVER = "sql_server"
    AZURE_SQL = "azure_sql"
    MYSQL = "mysql"
    SNOWFLAKE = "snowflake"
    AZURE_SYNAPSE = "azure_synapse"


class CDCMode(str, Enum):
    NONE = "none"
    TIMESTAMP = "timestamp"
    CT = "change_tracking"  # SQL Server Change Tracking
    CDC = "cdc"  # SQL Server CDC / MySQL binlog


class SourceConnection(BaseModel):
    """Connection details for a source database.

    Relational sources (SQL Server / Azure SQL / MySQL) use
    host/port/database/username/password. Cloud data warehouses such as
    Snowflake use the ``account`` / ``warehouse`` / ``role`` fields
    instead (``host``/``port`` are then unused). All warehouse-specific
    fields are optional so the relational path is unaffected.
    """

    client_id: str
    source_id: str = Field(..., description="Unique identifier for this source")
    source_type: SourceType
    host: str = ""
    port: int = Field(1433, ge=1, le=65535)
    database: str = ""
    username: str = ""
    password: str = ""  # Encrypted at rest
    extra_params: dict = Field(default_factory=dict)
    use_ssl: bool = False

    # ── Snowflake-source specific (optional) ──
    account: Optional[str] = Field(None, description="Snowflake account identifier")
    warehouse: Optional[str] = Field(None, description="Snowflake warehouse for reads")
    role: Optional[str] = Field(None, description="Snowflake role")
    snowflake_schema: Optional[str] = Field(None, description="Default schema for Snowflake source")


class TableSelection(BaseModel):
    schema_name: str
    table_name: str
    include: bool = True
    cdc_mode: CDCMode = CDCMode.NONE
    cdc_column: Optional[str] = None  # For timestamp-based CDC
    partition_column: Optional[str] = None  # For parallel reads
    filter_clause: Optional[str] = None  # WHERE clause filter


class SourceConfig(BaseModel):
    """Full source configuration for a client."""

    connection: SourceConnection
    selected_tables: List[TableSelection] = Field(default_factory=list)


class ConnectionTestResult(BaseModel):
    source_id: str
    success: bool
    message: str
    server_version: Optional[str] = None
    database_count: int = 0


class SchemaDiscoveryResult(BaseModel):
    source_id: str
    schemas: List[str]
    tables: List[dict]  # [{schema, table, row_count_estimate, column_count}]
