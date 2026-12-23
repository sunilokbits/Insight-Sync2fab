"""Settings Cart – Snowflake environment configuration models."""

from __future__ import annotations

from enum import Enum
from typing import Optional, List

from pydantic import BaseModel, Field


class CloudProvider(str, Enum):
    AWS = "aws"
    AZURE = "azure"
    GCP = "gcp"


class SnowflakeEdition(str, Enum):
    STANDARD = "standard"
    ENTERPRISE = "enterprise"
    BUSINESS_CRITICAL = "business_critical"


class WarehouseSize(str, Enum):
    XSMALL = "X-Small"
    SMALL = "Small"
    MEDIUM = "Medium"
    LARGE = "Large"
    XLARGE = "X-Large"
    XXLARGE = "2X-Large"
    XXXLARGE = "3X-Large"
    XXXXLARGE = "4X-Large"


class WarehouseConfig(BaseModel):
    name: str = Field(..., description="Warehouse name")
    size: WarehouseSize = WarehouseSize.MEDIUM
    auto_suspend_seconds: int = Field(300, ge=60)
    auto_resume: bool = True
    min_cluster_count: int = Field(1, ge=1)
    max_cluster_count: int = Field(1, ge=1)
    scaling_policy: str = Field("STANDARD", pattern="^(STANDARD|ECONOMY)$")


class RoleConfig(BaseModel):
    role_name: str
    parent_role: Optional[str] = None
    granted_privileges: List[str] = Field(default_factory=list)


class SchemaConfig(BaseModel):
    database_name: str
    schema_name: str
    managed_access: bool = False
    tags: dict[str, str] = Field(default_factory=dict)


class StageConfig(BaseModel):
    name: str
    stage_type: str = Field("INTERNAL", pattern="^(INTERNAL|EXTERNAL)$")
    url: Optional[str] = None
    storage_integration: Optional[str] = None
    file_format: Optional[str] = None


# ── Metadata-Driven Architecture ──────────────────────────

class LoadType(str, Enum):
    FULL = "full"
    INCREMENTAL = "incremental"


class LayerConfig(BaseModel):
    """Configuration for a single architecture layer (RAW / BRONZE / SILVER)."""
    schema_name: str = Field(..., description="Snowflake schema for this layer")
    enabled: bool = True
    description: str = ""


class EngineType(str, Enum):
    PANDAS = "pandas"
    SPARK = "spark"


class TableJobConfig(BaseModel):
    """Per-table metadata entry driving the migration job."""
    source_schema: str
    source_table: str
    load_type: LoadType = LoadType.FULL
    incremental_column: Optional[str] = None  # e.g. updated_at, id
    primary_key: Optional[str] = None
    pii_columns: List[str] = Field(default_factory=list)  # columns to mask with xxxxxxxxxxxx
    engine: EngineType = EngineType.PANDAS  # pandas (write_pandas) or spark (PySpark)
    raw_schema: str = "RAW"
    bronze_schema: str = "BRONZE"
    silver_schema: str = "SILVER"
    enabled: bool = True
    schedule_cron: Optional[str] = None  # e.g. "0 */6 * * *"
    notes: str = ""


class MetadataDrivenConfig(BaseModel):
    """Metadata-driven architecture settings (Raw → Bronze → Silver)."""
    enabled: bool = False
    layers: List[LayerConfig] = Field(default_factory=lambda: [
        LayerConfig(schema_name="RAW", description="Landing zone – exact copy from source"),
        LayerConfig(schema_name="BRONZE", description="Cleansed, typed, deduped"),
        LayerConfig(schema_name="SILVER", description="Business-ready, conformed, enriched"),
    ])
    table_jobs: List[TableJobConfig] = Field(default_factory=list)


class SnowflakeEnvironmentConfig(BaseModel):
    """Complete Snowflake environment definition – one per client."""

    client_id: str = Field(..., description="Unique client identifier")
    account: str
    cloud: CloudProvider = CloudProvider.AWS
    region: str = "us-east-1"
    edition: SnowflakeEdition = SnowflakeEdition.ENTERPRISE

    # Credentials (stored encrypted in practice)
    user: str
    password: str  # Will be encrypted at rest
    role: str = "SYSADMIN"

    # Infrastructure to auto-deploy
    warehouses: List[WarehouseConfig] = Field(default_factory=list)
    roles: List[RoleConfig] = Field(default_factory=list)
    databases: List[str] = Field(default_factory=list)
    schemas: List[SchemaConfig] = Field(default_factory=list)
    stages: List[StageConfig] = Field(default_factory=list)

    # Metadata-driven architecture
    metadata_config: MetadataDrivenConfig = Field(default_factory=MetadataDrivenConfig)

    # Account type
    is_trial: bool = False


class SettingsResponse(BaseModel):
    client_id: str
    status: str
    deployed_objects: dict = Field(default_factory=dict)
    message: str = ""
