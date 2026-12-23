"""Migration-path service – reads the central registry and manages the
migration-path selection on a client config.

This is the single place the rest of the app asks:
  * "which paths exist?"
  * "which pages are visible for this client's path?"
  * "set this client to snowflake_to_fabric"
"""

from __future__ import annotations

from typing import List, Optional

from app.config.migration_config import get_registry, get_path
from app.models.migration_path_model import MigrationPath, MigrationPathRegistry
from app.services.client_service import ClientService


class MigrationPathService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()

    # ── Registry ─────────────────────────────────────────
    def registry(self) -> MigrationPathRegistry:
        return get_registry()

    def list_paths(self) -> List[MigrationPath]:
        return list(get_registry().paths.values())

    def get_path(self, path_key: Optional[str]) -> MigrationPath:
        return get_path(path_key)

    # ── Per-client selection ─────────────────────────────
    def get_client_path_key(self, client_id: str) -> str:
        cfg = self._clients.get_client(client_id)
        if cfg and cfg.migration_path:
            return cfg.migration_path
        return get_registry().default_path_key()

    def get_client_path(self, client_id: str) -> MigrationPath:
        return get_path(self.get_client_path_key(client_id))

    def visible_pages(self, client_id: str) -> List[str]:
        return list(self.get_client_path(client_id).visible_pages)

    def is_page_visible(self, client_id: str, page_path: str) -> bool:
        pages = self.visible_pages(client_id)
        # Always allow non-cart utility pages
        if page_path in ("/help", "/users", "/login", "/logout"):
            return True
        return page_path in pages

    def set_client_path(self, client_id: str, path_key: str, source_type: Optional[str] = None) -> MigrationPath:
        """Persist a path selection on the client, syncing source/dest types.

        ``source_type`` lets a caller pick the exact source within a path
        that supports several (e.g. "azure_sql" vs "sql_server" vs "mysql"
        for sql_to_snowflake), rather than always falling back to the first.
        """
        path = get_path(path_key)
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")

        cfg.migration_path = path.key
        cfg.destination_type = path.destination_type
        if source_type and (not path.source_types or source_type in path.source_types):
            cfg.source_type = source_type
        elif cfg.source_type not in path.source_types and path.source_types:
            cfg.source_type = path.source_types[0]
        self._clients.update_client(client_id, cfg)
        return path

    def path_context(self, client_id: str) -> dict:
        """Template-friendly context describing the active path."""
        path = self.get_client_path(client_id)
        reg = get_registry()
        cfg = self._clients.get_client(client_id)
        source_type = cfg.source_type if cfg else (path.source_types[0] if path.source_types else "")
        # A source type the active path doesn't support (e.g. "snowflake" left
        # behind on sqlserver_to_fabric) would show the wrong source everywhere.
        if path.source_types and source_type not in path.source_types:
            source_type = path.source_types[0]

        # Build the indicator from the ACTUAL selected source/destination
        # (not just the path's static default) so e.g. picking "Azure SQL"
        # shows "Azure SQL → Snowflake" rather than the generic path label.
        src_desc = reg.sources.get(source_type)
        dst_desc = reg.destinations.get(path.destination_type)
        indicator = path.indicator.model_dump()
        if src_desc:
            indicator["source_label"] = src_desc.label
            indicator["source_icon"] = src_desc.icon
        if dst_desc:
            indicator["dest_label"] = dst_desc.label
            indicator["dest_icon"] = dst_desc.icon

        return {
            "migration_path": path.key,
            "source_type": source_type,
            "source_types": list(path.source_types or []),
            "destination_type": path.destination_type,
            "path_label": path.label,
            "indicator": indicator,
            "visible_pages": path.visible_pages,
            "features": path.features,
            "all_paths": [
                {"key": p.key, "label": p.label, "default": p.default}
                for p in reg.paths.values()
            ],
        }
