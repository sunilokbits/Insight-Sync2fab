"""Central migration-path registry loader.

Loads config/migration_paths.yaml into a MigrationPathRegistry. If the
file is missing or malformed, a built-in default registry is returned so
the platform always keeps at least the original SQL → Snowflake path
working (fail-safe, never fail-closed).
"""

from __future__ import annotations

import logging
import os
from functools import lru_cache
from pathlib import Path
from typing import Optional

import yaml

from app.models.migration_path_model import (
    MigrationPath,
    MigrationPathRegistry,
    PathIndicator,
    SourceDescriptor,
    DestinationDescriptor,
)

logger = logging.getLogger(__name__)


def _config_path() -> Path:
    """Locate config/migration_paths.yaml.

    Honours MIGRATION_CONFIG_DIR, else walks up from this file to find the
    repo-level ``config`` directory (sibling of ``backend``).
    """
    env_dir = os.getenv("MIGRATION_CONFIG_DIR")
    if env_dir:
        return Path(env_dir) / "migration_paths.yaml"

    here = Path(__file__).resolve()
    # backend/app/config/migration_config.py → repo root is 3 parents up
    for parent in here.parents:
        candidate = parent / "config" / "migration_paths.yaml"
        if candidate.exists():
            return candidate
    # Fallback to the conventional location
    return here.parents[3] / "config" / "migration_paths.yaml"


def _builtin_registry() -> MigrationPathRegistry:
    """Hard-coded fallback matching the shipped YAML defaults."""
    return MigrationPathRegistry(
        sources={
            "sql_server": SourceDescriptor(key="sql_server", label="SQL Server", icon="storage"),
            "azure_sql": SourceDescriptor(key="azure_sql", label="Azure SQL", icon="storage"),
            "mysql": SourceDescriptor(key="mysql", label="MySQL", icon="storage"),
            "snowflake": SourceDescriptor(key="snowflake", label="Snowflake", icon="ac_unit", category="cloud_dw"),
            "azure_synapse": SourceDescriptor(key="azure_synapse", label="Azure Synapse Analytics", icon="hub", category="cloud_dw"),
        },
        destinations={
            "snowflake": DestinationDescriptor(key="snowflake", label="Snowflake", icon="ac_unit"),
            "fabric": DestinationDescriptor(key="fabric", label="Microsoft Fabric", icon="hexagon"),
        },
        paths={
            "sql_to_snowflake": MigrationPath(
                key="sql_to_snowflake",
                label="SQL → Snowflake",
                source_types=["sql_server", "azure_sql", "mysql"],
                destination_type="snowflake",
                default=True,
                indicator=PathIndicator(
                    source_label="SQL Server", source_icon="storage",
                    dest_label="Snowflake", dest_icon="ac_unit",
                ),
                visible_pages=[
                    "/dashboard", "/settings", "/assessment", "/job-configuration",
                    "/scheduler", "/conversion", "/data-migration", "/validation",
                    "/monitoring", "/cost-governance", "/reports", "/data-modeling",
                ],
                type_mapping_file="type_mappings.yaml",
                features={"snowflake_metadata_discovery": False, "fabric_validation": False},
            ),
            "snowflake_to_fabric": MigrationPath(
                key="snowflake_to_fabric",
                label="Snowflake → Microsoft Fabric",
                source_types=["snowflake"],
                destination_type="fabric",
                default=False,
                indicator=PathIndicator(
                    source_label="Snowflake", source_icon="ac_unit",
                    dest_label="Microsoft Fabric", dest_icon="hexagon",
                ),
                visible_pages=[
                    "/dashboard", "/settings", "/assessment", "/job-configuration",
                    "/scheduler", "/conversion", "/data-migration",
                    "/validation", "/monitoring", "/cost-governance", "/reports", "/data-modeling",
                ],
                type_mapping_file="snowflake_to_fabric_type_mappings.yaml",
                features={"snowflake_metadata_discovery": True, "fabric_validation": True},
            ),
            "synapse_to_fabric": MigrationPath(
                key="synapse_to_fabric",
                label="Azure Synapse Analytics → Microsoft Fabric",
                source_types=["azure_synapse"],
                destination_type="fabric",
                default=False,
                indicator=PathIndicator(
                    source_label="Azure Synapse Analytics", source_icon="hub",
                    dest_label="Microsoft Fabric", dest_icon="hexagon",
                ),
                visible_pages=[
                    "/dashboard", "/settings", "/assessment", "/job-configuration",
                    "/scheduler", "/conversion", "/data-migration",
                    "/validation", "/monitoring", "/cost-governance", "/reports", "/data-modeling",
                ],
                type_mapping_file="synapse_to_fabric_type_mappings.yaml",
                features={"snowflake_metadata_discovery": True, "fabric_validation": True},
            ),
            "sqlserver_to_fabric": MigrationPath(
                key="sqlserver_to_fabric",
                label="SQL Server → Microsoft Fabric",
                source_types=["sql_server", "azure_sql"],
                destination_type="fabric",
                default=False,
                indicator=PathIndicator(
                    source_label="SQL Server", source_icon="storage",
                    dest_label="Microsoft Fabric", dest_icon="hexagon",
                ),
                visible_pages=[
                    "/dashboard", "/settings", "/assessment", "/job-configuration",
                    "/scheduler", "/conversion", "/data-migration",
                    "/validation", "/monitoring", "/cost-governance", "/reports", "/data-modeling",
                ],
                type_mapping_file="synapse_to_fabric_type_mappings.yaml",
                features={"snowflake_metadata_discovery": True, "fabric_validation": True},
            ),
        },
    )


def _parse_registry(raw: dict) -> MigrationPathRegistry:
    sources = {
        k: SourceDescriptor(key=k, **(v or {}))
        for k, v in (raw.get("sources") or {}).items()
    }
    destinations = {
        k: DestinationDescriptor(key=k, **(v or {}))
        for k, v in (raw.get("destinations") or {}).items()
    }
    paths: dict[str, MigrationPath] = {}
    for k, v in (raw.get("migration_paths") or {}).items():
        v = v or {}
        ind = v.get("indicator") or {}
        paths[k] = MigrationPath(
            key=k,
            label=v.get("label", k),
            description=v.get("description", ""),
            source_types=v.get("source_types", []),
            destination_type=v.get("destination_type", "snowflake"),
            default=bool(v.get("default", False)),
            indicator=PathIndicator(
                source_label=ind.get("source_label", "Source"),
                source_icon=ind.get("source_icon", "storage"),
                dest_label=ind.get("dest_label", "Destination"),
                dest_icon=ind.get("dest_icon", "cloud"),
            ),
            visible_pages=v.get("visible_pages", []),
            type_mapping_file=v.get("type_mapping_file"),
            features=v.get("features", {}) or {},
            layers=v.get("layers", {}) or {},
        )
    return MigrationPathRegistry(sources=sources, destinations=destinations, paths=paths)


@lru_cache(maxsize=1)
def get_registry() -> MigrationPathRegistry:
    """Return the cached migration-path registry."""
    path = _config_path()
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        registry = _parse_registry(raw or {})
        if not registry.paths:
            raise ValueError("no migration_paths defined")
        return registry
    except FileNotFoundError:
        logger.warning("migration_paths.yaml not found at %s – using built-in defaults", path)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to load migration_paths.yaml (%s) – using built-in defaults", exc)
    return _builtin_registry()


def config_dir() -> Path:
    """Directory holding the migration config + type-mapping files."""
    return _config_path().parent


def get_path(path_key: Optional[str]) -> MigrationPath:
    """Return a MigrationPath by key, falling back to the default path."""
    registry = get_registry()
    if path_key and path_key in registry.paths:
        return registry.paths[path_key]
    return registry.paths[registry.default_path_key()]
