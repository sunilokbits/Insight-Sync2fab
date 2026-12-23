"""Fabric destination service.

Manages the Fabric destination connection on a client config and runs
connection tests + workspace/lakehouse/permission validation via
engine.fabric_connector.
"""

from __future__ import annotations

import logging
from typing import Optional

from app.engine import fabric_connector as fabric
from app.models.destination_model import (
    FabricConnection,
    FabricEnvironmentConfig,
    FabricLayerTarget,
    FabricValidationResult,
    FabricConnectionTestResult,
)
from app.services.client_service import ClientService
from app.services.connection_config_service import ConnectionConfigService
from app.services.control_store import ControlStore, TABLE_JOBS as _TABLE_JOBS, CONTROL_LAYER
from app.services import keyvault_service

logger = logging.getLogger(__name__)


class FabricService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._control = ControlStore(self._clients)
        self._conn_cfg = ConnectionConfigService()

    # ── Persistence ───────────────────────────────────────
    def get_fabric_env(self, client_id: str) -> Optional[FabricEnvironmentConfig]:
        cfg = self._clients.get_client(client_id)
        return cfg.fabric_env if cfg else None

    def save_fabric_connection(self, client_id: str, conn: FabricConnection) -> FabricEnvironmentConfig:
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        # Never persist the raw service-principal secret to the client
        # config file — it is always resolved from Azure Key Vault at the
        # moment it's needed (see ``_resolve_secret_from_vault``). Strip it
        # here even if the browser sent one, so it never lands on disk.
        conn = conn.model_copy(update={"aad_client_secret": None})
        # Preserve existing layer_schemas + per-layer targets if present
        existing = cfg.fabric_env
        env = FabricEnvironmentConfig(
            connection=conn,
            layer_schemas=existing.layer_schemas if existing else ["bronze", "silver", "gold"],
            layer_targets=existing.layer_targets if existing else {},
        )
        cfg.fabric_env = env
        # Keep destination_type in sync
        cfg.destination_type = "fabric"
        self._clients.update_client(client_id, cfg)
        return env

    def _resolve_secret_from_vault(self, client_id: str) -> str:
        """Fetch this client's Fabric service-principal secret from Azure Key
        Vault, honoring a per-client vault/secret-name override if one was
        saved via the Settings page's Key Vault section. Raises
        ``keyvault_service.KeyVaultError`` on failure."""
        kv = self._conn_cfg.get(client_id).keyvault
        return keyvault_service.get_destination_secret(
            "fabric",
            vault_name=kv.vault_name if kv else None,
            vault_url=kv.vault_url if kv else None,
            secret_name_override=keyvault_service.destination_secret_override(kv, "fabric"),
        )

    def _with_resolved_secret(self, client_id: str, conn: FabricConnection) -> FabricConnection:
        """Return ``conn`` with its ``aad_client_secret`` filled in from Key
        Vault (never persisted). Key Vault is authoritative; if it can't be
        reached, fall back to whatever secret (if any) is already on the
        connection so previously-working setups don't regress. Raises
        ValueError only if neither source yields a secret."""
        try:
            secret = self._resolve_secret_from_vault(client_id)
            return conn.model_copy(update={"aad_client_secret": secret})
        except keyvault_service.KeyVaultError as exc:
            if conn.aad_client_secret:
                return conn
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    def save_layers(self, client_id: str, layer_targets: dict, layer_map: dict) -> FabricEnvironmentConfig:
        """Persist per-layer Fabric targets (bronze/silver/gold) and the
        source-schema→layer map. Requires a Fabric connection first.

        This merges into any existing layer_targets rather than replacing
        the whole map: a layer omitted from `layer_targets` (e.g. because
        its form field was blank when a background auto-save fired) keeps
        its previously-saved value instead of being silently deleted. A
        layer explicitly submitted with an empty item_name is treated as an
        intentional clear and is removed.
        """
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        if not cfg.fabric_env:
            raise ValueError("Save the Fabric connection before configuring layers.")
        targets: dict[str, FabricLayerTarget] = dict(cfg.fabric_env.layer_targets or {})
        for layer, spec in (layer_targets or {}).items():
            spec = spec or {}
            item_name = spec.get("item_name") or None
            if not item_name:
                targets.pop(layer, None)
                continue
            targets[layer] = FabricLayerTarget(
                layer=layer,
                item_type=spec.get("item_type", "lakehouse"),
                item_name=item_name,
                target_schema=spec.get("target_schema", "dbo"),
            )
        cfg.fabric_env.layer_targets = targets
        if layer_map:
            cfg.fabric_layer_map = layer_map
        self._clients.update_client(client_id, cfg)
        return cfg.fabric_env

    def get_layers(self, client_id: str) -> dict:
        cfg = self._clients.get_client(client_id)
        if not cfg or not cfg.fabric_env:
            return {"layer_targets": {}, "layer_map": {}}
        return {
            "layer_targets": {k: v.model_dump() for k, v in (cfg.fabric_env.layer_targets or {}).items()},
            "layer_map": cfg.fabric_layer_map or {},
        }

    def _resolve_connection(self, client_id: str, override: Optional[FabricConnection] = None) -> FabricConnection:
        if override is not None:
            return override
        env = self.get_fabric_env(client_id)
        if not env:
            raise ValueError("No Fabric destination configured for this client.")
        return self._with_resolved_secret(client_id, env.connection)

    # ── Operations ────────────────────────────────────────
    def test_connection(self, client_id: str, override: Optional[FabricConnection] = None) -> FabricConnectionTestResult:
        try:
            conn = self._resolve_connection(client_id, override)
        except ValueError as exc:
            return FabricConnectionTestResult(success=False, message=str(exc))
        return fabric.test_connection(conn)

    def validate(self, client_id: str, override: Optional[FabricConnection] = None) -> FabricValidationResult:
        try:
            conn = self._resolve_connection(client_id, override)
        except ValueError as exc:
            return FabricValidationResult(success=False, message=str(exc))
        return fabric.validate_destination(conn)

    def dependencies(self) -> dict:
        return fabric.dependencies_available()

    def list_items(self, client_id: str, override: Optional[FabricConnection] = None) -> dict:
        """List Lakehouses + Warehouses in the workspace (for mapping UI)."""
        try:
            conn = self._resolve_connection(client_id, override)
        except ValueError as exc:
            return {"success": False, "message": str(exc), "lakehouses": [], "warehouses": []}
        return fabric.list_workspace_items(conn)

    def _layer_target(self, conn: FabricConnection, cfg, layer: str) -> dict:
        """Resolve the workspace/item GUIDs for a medallion layer, honoring
        a per-layer target override if one was configured, else falling
        back to the connection's default lakehouse/warehouse. ``conn`` must
        already have its secret resolved (see ``_with_resolved_secret``)."""
        lt = (cfg.fabric_env.layer_targets or {}).get(layer)
        if lt and lt.item_name:
            it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
            return fabric.resolve_item_target(conn, it, lt.item_name)
        return fabric.resolve_target(conn)

    def clean_all_layers(self, client_id: str) -> dict:
        """Danger-zone operation: delete every Delta table found under the
        Bronze, Silver and Control (LH_Control) lakehouses' Tables/ area,
        AND the raw landing Parquet files under Bronze's Files/bronze/
        area (written by ``fabric_migration_service`` / the Fabric Spark
        notebook at ``Files/bronze/<source>/<table>/<run_id>/``).

        Does not delete the Lakehouse items themselves — only their table
        and file data — so the layer targets remain configured for future
        runs.

        Never raises; returns a per-layer breakdown so the UI can show
        exactly what was (or wasn't) cleaned:
        {"success": bool, "layers": [{"layer", "item_id", "tables_deleted": [...],
                                       "tables_failed": [...], "files_deleted": [...],
                                       "files_failed": [...], "message"}]}
        """
        cfg = self._clients.get_client(client_id)
        if not cfg:
            return {"success": False, "message": f"Client '{client_id}' not found", "layers": []}
        if not cfg.fabric_env:
            return {"success": False, "message": "No Fabric destination configured.", "layers": []}
        try:
            conn = self._with_resolved_secret(client_id, cfg.fabric_env.connection)
        except ValueError as exc:
            return {"success": False, "message": str(exc), "layers": []}

        results = []
        overall_ok = True
        for layer in ("bronze", "silver", CONTROL_LAYER):
            entry = {
                "layer": layer, "tables_deleted": [], "tables_failed": [],
                "files_deleted": [], "files_failed": [], "message": "",
            }
            try:
                target = self._layer_target(conn, cfg, layer)
            except Exception as exc:  # noqa: BLE001
                entry["message"] = f"Could not resolve target: {exc}"
                overall_ok = False
                results.append(entry)
                continue

            entry["item_id"] = target["item_id"]
            listing = fabric.list_lakehouse_tables(conn, target)
            if not listing.get("success"):
                entry["message"] = listing.get("message", "Could not list tables.")
                overall_ok = False
            else:
                for table in listing.get("tables", []):
                    res = fabric.delete_delta_table(conn, target, table)
                    if res.get("success"):
                        entry["tables_deleted"].append(table)
                    else:
                        entry["tables_failed"].append({"table": table, "message": res.get("message", "unknown error")})
                        overall_ok = False

                # LH_Control's own tables (table_jobs, watermarks, schedules,
                # run history, etc.) were just wiped above. get_table_jobs()
                # reads live from LH_Control.table_jobs with no local cache,
                # so previously-enabled tables correctly stop showing as
                # checked on the Job Configuration page once this runs.

            # Bronze also has raw landing Parquet files under Files/bronze/
            # (one subfolder per source system) — clean those up too.
            if layer == "bronze":
                dir_listing = fabric.list_onelake_directory(conn, target, "bronze")
                if not dir_listing.get("success"):
                    if dir_listing.get("message"):
                        entry["message"] = (entry["message"] + " " if entry["message"] else "") + \
                            f"Files listing: {dir_listing['message']}"
                        overall_ok = False
                else:
                    for sub in dir_listing.get("entries", []):
                        if not sub.get("is_directory"):
                            continue
                        rel = f"bronze/{sub['name']}"
                        res = fabric.delete_onelake_path(conn, target, rel)
                        if res.get("success"):
                            entry["files_deleted"].append(rel)
                        else:
                            entry["files_failed"].append({"path": rel, "message": res.get("message", "unknown error")})
                            overall_ok = False

            parts = []
            if entry["tables_deleted"] or entry["tables_failed"]:
                parts.append(
                    f"{len(entry['tables_deleted'])} table(s) deleted"
                    + (f", {len(entry['tables_failed'])} failed" if entry["tables_failed"] else "")
                )
            if entry["files_deleted"] or entry["files_failed"]:
                parts.append(
                    f"{len(entry['files_deleted'])} landing folder(s) deleted"
                    + (f", {len(entry['files_failed'])} failed" if entry["files_failed"] else "")
                )
            if not parts:
                parts.append("Already empty — nothing to delete.")
            entry["message"] = (entry["message"] + " " if entry["message"] else "") + "; ".join(parts)
            results.append(entry)

        return {"success": overall_ok, "layers": results}

    # ── Job Configuration: per-table job list ──────────────
    # LH_Control.TABLE_JOBS is the sole source of truth (merge/upsert on
    # job_id). No local JSON file is read or written for this data — do not
    # reintroduce a cfg.fabric_table_jobs-style cache here.
    def get_table_jobs(self, client_id: str) -> list[dict]:
        # LH_Control is the sole source of truth — no local JSON fallback/cache.
        # An empty result here is trusted as-is (e.g. after Clean All Layers).
        return self._control.read_rows(client_id, _TABLE_JOBS, json_cols={"pii_columns"})

    def save_table_jobs(self, client_id: str, table_jobs: list[dict]) -> list[dict]:
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        jobs = []
        for j in table_jobs or []:
            j = dict(j)
            j.setdefault("job_id", f"{j.get('source_schema','')}.{j.get('source_table','')}")
            jobs.append(j)
        # LH_Control is the sole source of truth — do not persist to the
        # local per-client JSON store at all (no cfg.fabric_table_jobs cache).
        self._control.write_rows(client_id, _TABLE_JOBS, jobs, mode="merge", merge_keys=["job_id"])
        return jobs

    # ── Control Lakehouse: eager metadata-table provisioning ──
    def init_control_tables(self, client_id: str) -> dict:
        return self._control.init_tables(client_id)

    def control_status(self, client_id: str) -> dict:
        return self._control.status(client_id)

    # ── Conversion overrides: per-column target type ───────
    def get_type_overrides(self, client_id: str) -> dict:
        cfg = self._clients.get_client(client_id)
        return (cfg.fabric_type_overrides if cfg else {}) or {}

    def set_type_override(self, client_id: str, schema_name: str, table_name: str,
                          column_name: str, target_type: str) -> dict:
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        key = f"{schema_name}.{table_name}.{column_name}"
        overrides = dict(cfg.fabric_type_overrides or {})
        overrides[key] = target_type
        cfg.fabric_type_overrides = overrides
        self._clients.update_client(client_id, cfg)
        return overrides
