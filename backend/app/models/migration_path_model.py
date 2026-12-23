"""Migration-path models – the central source/destination/path abstraction.

Mirrors config/migration_paths.yaml. These models describe *what paths
exist* and *which pages are visible* for each; they are read-only
descriptors loaded by MigrationPathService.
"""

from __future__ import annotations

from typing import Optional, List, Dict

from pydantic import BaseModel, Field


class SourceDescriptor(BaseModel):
    key: str
    label: str
    icon: str = "storage"
    category: str = "relational"


class DestinationDescriptor(BaseModel):
    key: str
    label: str
    icon: str = "cloud"


class PathIndicator(BaseModel):
    """Data for the 'Source → Destination' UI indicator."""
    source_label: str
    source_icon: str = "storage"
    dest_label: str
    dest_icon: str = "cloud"


class MigrationPath(BaseModel):
    """A supported source→destination migration path."""
    key: str
    label: str
    description: str = ""
    source_types: List[str] = Field(default_factory=list)
    destination_type: str = "snowflake"
    default: bool = False
    indicator: PathIndicator
    visible_pages: List[str] = Field(default_factory=list)
    type_mapping_file: Optional[str] = None
    features: Dict[str, bool] = Field(default_factory=dict)
    # Optional medallion layer topology (bronze/silver/gold → item_type, migrated, …)
    layers: Dict[str, dict] = Field(default_factory=dict)


class MigrationPathRegistry(BaseModel):
    """The full registry loaded from migration_paths.yaml."""
    sources: Dict[str, SourceDescriptor] = Field(default_factory=dict)
    destinations: Dict[str, DestinationDescriptor] = Field(default_factory=dict)
    paths: Dict[str, MigrationPath] = Field(default_factory=dict)

    def default_path_key(self) -> str:
        for key, p in self.paths.items():
            if p.default:
                return key
        return next(iter(self.paths), "sql_to_snowflake")


class ClientPathState(BaseModel):
    """The migration-path selection stored on a client config."""
    source_type: str
    destination_type: str
    migration_path: str
