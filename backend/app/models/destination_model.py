"""Destination models – target systems for a migration.

Supports Snowflake (the original destination) and Microsoft Fabric
(Lakehouse / Warehouse). Fabric config is fully optional so that adding
it never affects the existing SQL → Snowflake path.
"""

from __future__ import annotations

from enum import Enum
from typing import Optional, List

from pydantic import BaseModel, Field


class DestinationType(str, Enum):
    SNOWFLAKE = "snowflake"
    FABRIC = "fabric"


class FabricItemType(str, Enum):
    """The kind of Fabric artifact data is written into."""
    LAKEHOUSE = "lakehouse"
    WAREHOUSE = "warehouse"


class FabricAuthMethod(str, Enum):
    """How the platform authenticates to Microsoft Fabric."""
    SERVICE_PRINCIPAL = "service_principal"   # tenant_id + client_id + client_secret
    ACCESS_TOKEN = "access_token"             # pre-obtained bearer token


class FabricConnection(BaseModel):
    """Connection details for a Microsoft Fabric destination."""

    client_id: str = Field(..., description="Owning migration client_id (not the AAD app id)")

    # Fabric object addressing
    workspace: str = Field(..., description="Fabric workspace name or GUID")
    workspace_id: Optional[str] = Field(None, description="Resolved workspace GUID")
    item_type: FabricItemType = FabricItemType.LAKEHOUSE
    lakehouse: Optional[str] = Field(None, description="Lakehouse name (when item_type=lakehouse)")
    lakehouse_id: Optional[str] = Field(None, description="Resolved lakehouse GUID")
    warehouse: Optional[str] = Field(None, description="Warehouse name (when item_type=warehouse)")

    # Authentication (Azure AD / Entra ID)
    auth_method: FabricAuthMethod = FabricAuthMethod.SERVICE_PRINCIPAL
    tenant_id: Optional[str] = Field(None, description="Entra ID tenant GUID")
    aad_client_id: Optional[str] = Field(None, description="Service principal (app) client id")
    aad_client_secret: Optional[str] = Field(None, description="Service principal secret – encrypted at rest")
    access_token: Optional[str] = Field(None, description="Bearer token when auth_method=access_token")

    # OneLake / target layout
    onelake_endpoint: str = Field(
        "https://onelake.dfs.fabric.microsoft.com",
        description="OneLake DFS endpoint",
    )
    target_schema: str = Field("dbo", description="Target schema inside the lakehouse/warehouse")

    extra_params: dict = Field(default_factory=dict)


class FabricLayerTarget(BaseModel):
    """Where a single medallion layer lands in Fabric.

    Bronze/Silver default to Lakehouses (Delta), Gold to a Warehouse
    (T-SQL). ``item_name`` is the lakehouse/warehouse display name (or
    GUID) inside the same workspace as ``FabricConnection``.
    """
    layer: str                       # "bronze" | "silver" | "gold"
    item_type: FabricItemType = FabricItemType.LAKEHOUSE
    item_name: Optional[str] = None  # lakehouse/warehouse name in the workspace
    target_schema: str = "dbo"       # schema (warehouse) / logical grouping


class FabricEnvironmentConfig(BaseModel):
    """Complete Fabric destination definition – one per client."""

    connection: FabricConnection
    # Bronze/Silver/Gold style layer schemas inside the lakehouse (legacy)
    layer_schemas: List[str] = Field(default_factory=lambda: ["bronze", "silver", "gold"])

    # Per-layer physical targets (medallion). When empty, the migration
    # falls back to the single ``connection`` target for back-compat.
    #   {"bronze": FabricLayerTarget(item_type=lakehouse, item_name="bronze_lh"),
    #    "silver": FabricLayerTarget(item_type=lakehouse, item_name="silver_lh"),
    #    "gold":   FabricLayerTarget(item_type=warehouse, item_name="gold_wh")}
    layer_targets: dict[str, FabricLayerTarget] = Field(default_factory=dict)


class FabricCheck(BaseModel):
    """Single validation check result."""
    name: str
    passed: bool
    message: str
    details: dict = Field(default_factory=dict)


class FabricValidationResult(BaseModel):
    """Aggregate result of validating a Fabric destination."""
    success: bool
    message: str = ""
    workspace: Optional[FabricCheck] = None
    lakehouse: Optional[FabricCheck] = None
    permissions: Optional[FabricCheck] = None
    checks: List[FabricCheck] = Field(default_factory=list)


class FabricConnectionTestResult(BaseModel):
    success: bool
    message: str
    authenticated: bool = False
    workspace_reachable: bool = False
