"""Client Configuration – master config tying all carts together."""

from __future__ import annotations

from typing import List, Optional
from datetime import datetime

from pydantic import BaseModel, Field

from .settings_model import SnowflakeEnvironmentConfig
from .source_model import SourceConfig
from .monitoring_model import AlertConfig
from .destination_model import FabricEnvironmentConfig


class ClientConfig(BaseModel):
    """
    Master configuration for a single client migration project.
    Every aspect of the migration is driven by this config – no hardcoding.
    """

    client_id: str = Field(..., description="Unique client identifier")
    client_name: str
    description: str = ""
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    # ── Central migration-path selection ──
    # Defaults keep every existing client on the original SQL → Snowflake
    # path with zero behavioural change.
    source_type: str = "azure_sql"
    destination_type: str = "snowflake"
    migration_path: str = "sql_to_snowflake"

    # Cart configs
    snowflake_env: Optional[SnowflakeEnvironmentConfig] = None
    sources: List[SourceConfig] = Field(default_factory=list)
    alert_config: Optional[AlertConfig] = None

    # Fabric destination (only populated on the snowflake_to_fabric path)
    fabric_env: Optional[FabricEnvironmentConfig] = None

    # Medallion mapping for snowflake_to_fabric: which SOURCE Snowflake
    # schemas feed each Fabric layer. RAW is folded into bronze, e.g.
    #   {"bronze": ["RAW", "BRONZE"]}
    # Silver/Gold are rebuilt in Fabric, so they are usually absent here.
    fabric_layer_map: dict[str, list[str]] = Field(default_factory=dict)


    # Conversion overrides (snowflake_to_fabric): per-column target type
    # overrides keyed "schema.table.column" -> Fabric type string.
    fabric_type_overrides: dict[str, str] = Field(default_factory=dict)

    # Workflow state
    current_step: str = "settings"  # settings|source|assessment|conversion|migration|validation
    is_active: bool = True

    # Tags / metadata
    tags: dict[str, str] = Field(default_factory=dict)


class ClientListItem(BaseModel):
    client_id: str
    client_name: str
    current_step: str
    is_active: bool
    source_count: int = 0
    created_at: Optional[datetime] = None


class ClientListResponse(BaseModel):
    clients: List[ClientListItem] = Field(default_factory=list)
    total: int = 0
