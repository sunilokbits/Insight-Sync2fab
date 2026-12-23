"""Snowflake → Fabric SQL object conversion service (views/procedures/functions).

Companion to ``fabric_data_modeling_service.py``: discovers Snowflake
source objects (via SHOW/GET_DDL), runs them through
``FabricSqlConverter``, and — for views and procedures — deploys the
resulting T-SQL to the Fabric Gold Warehouse. Functions are never
deployed since Fabric Warehouse has no user-defined function support.
"""

from __future__ import annotations

import logging
import re
from typing import Optional

from app.engine import fabric_connector as fabric
from app.engine import snowflake_source_connector as sfsrc
from app.engine import synapse_source_connector as synsrc
from app.engine.fabric_sql_converter import FabricSqlConverter
from app.models.conversion_model import FabricSqlConversionReport, FabricSqlObjectRef, ObjectConversion
from app.models.source_model import SourceConnection, SourceType
from app.services.client_service import ClientService
from app.services import keyvault_service

logger = logging.getLogger(__name__)

_converter = FabricSqlConverter()
_SUPPORTED = (SourceType.SNOWFLAKE, SourceType.AZURE_SQL, SourceType.SQL_SERVER, SourceType.AZURE_SYNAPSE)


def _detect_language(ddl: str) -> str:
    m = re.search(r"\bLANGUAGE\s+(\w+)", ddl or "", re.IGNORECASE)
    return m.group(1).upper() if m else "SQL"


class FabricSqlConversionService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()

    def _cfg(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        return cfg

    def _source_conn(self, client_id: str) -> SourceConnection:
        """The active path's source (cfg.source_type) first, else any supported one."""
        cfg = self._cfg(client_id)
        src = next((s for s in cfg.sources if s.connection.source_type == cfg.source_type
                    and s.connection.source_type in _SUPPORTED), None) \
            or next((s for s in cfg.sources if s.connection.source_type in _SUPPORTED), None)
        if not src:
            raise ValueError("No Snowflake, Azure SQL, SQL Server or Synapse source connection configured. "
                             "Set it up on the Settings page.")
        return src.connection

    _snowflake_conn = _source_conn  # back-compat alias

    @staticmethod
    def _is_tsql(conn: SourceConnection) -> bool:
        return conn.source_type != SourceType.SNOWFLAKE

    @classmethod
    def _connector(cls, conn: SourceConnection):
        return synsrc if cls._is_tsql(conn) else sfsrc

    def _fabric_conn(self, client_id: str):
        cfg = self._cfg(client_id)
        if not cfg.fabric_env:
            raise ValueError("No Fabric destination configured. Set it up on the Settings page.")
        try:
            return keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    def _gold_target(self, client_id: str) -> dict:
        cfg = self._cfg(client_id)
        conn = self._fabric_conn(client_id)
        lt = (cfg.fabric_env.layer_targets or {}).get("gold")
        if lt and lt.item_name:
            it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
            return fabric.resolve_item_target(conn, it, lt.item_name)
        return fabric.resolve_target(conn)

    # ── Discovery ──────────────────────────────────────────
    def list_objects(self, client_id: str, database: str, schema: Optional[str] = None) -> dict:
        conn = self._source_conn(client_id)
        src = self._connector(conn)
        return {
            "views": src.list_views(conn, database, schema),
            "procedures": src.list_procedures(conn, database, schema),
            "functions": src.list_functions(conn, database, schema),
        }

    # ── Conversion ─────────────────────────────────────────
    def convert_objects(self, client_id: str, database: str, refs: list[FabricSqlObjectRef]) -> FabricSqlConversionReport:
        conn = self._source_conn(client_id)
        objects: list[ObjectConversion] = []
        tsql = self._is_tsql(conn)

        for ref in refs:
            obj_type = ref.object_type.lower()
            try:
                if tsql:
                    if obj_type not in ("view", "procedure", "function"):
                        continue
                    ddl = synsrc.get_object_ddl(conn, database, ref.schema_name, obj_type, ref.name)
                    convert = {"view": _converter.convert_tsql_view,
                               "procedure": _converter.convert_tsql_procedure,
                               "function": _converter.convert_tsql_function}[obj_type]
                    result = convert(ref.schema_name, ref.name, ddl)
                elif obj_type == "view":
                    ddl = sfsrc.get_object_ddl(conn, database, ref.schema_name, "view", ref.name)
                    result = _converter.convert_view(ref.schema_name, ref.name, ddl)
                elif obj_type == "procedure":
                    ddl = sfsrc.get_object_ddl(conn, database, ref.schema_name, "procedure", ref.name, ref.signature)
                    result = _converter.convert_procedure(ref.schema_name, ref.name, ddl, _detect_language(ddl))
                elif obj_type == "function":
                    ddl = sfsrc.get_object_ddl(conn, database, ref.schema_name, "function", ref.name, ref.signature)
                    result = _converter.convert_function(ref.schema_name, ref.name, ddl, language=_detect_language(ddl))
                else:
                    continue
            except Exception as exc:  # noqa: BLE001
                logger.warning("Fabric SQL conversion failed for %s.%s: %s", ref.schema_name, ref.name, exc)
                objects.append(ObjectConversion(
                    object_type=obj_type.upper(), source_schema=ref.schema_name, source_name=ref.name,
                    source_ddl="", target_ddl="", conversion_status="manual",
                    notes=f"Failed to fetch/convert: {exc}", warnings=[str(exc)],
                ))
                continue

            objects.append(ObjectConversion(
                object_type=obj_type.upper(), source_schema=ref.schema_name, source_name=ref.name,
                source_ddl=ddl, target_ddl=result.converted_sql, conversion_status=result.status,
                warnings=[w.message for w in result.warnings],
            ))

        report = FabricSqlConversionReport(client_id=client_id, database=database, objects=objects)
        report.views_converted = sum(1 for o in objects if o.object_type == "VIEW")
        report.procedures_converted = sum(1 for o in objects if o.object_type == "PROCEDURE")
        report.functions_converted = sum(1 for o in objects if o.object_type == "FUNCTION")
        report.auto_converted = sum(1 for o in objects if o.conversion_status == "auto")
        report.needs_review = sum(1 for o in objects if o.conversion_status == "needs_review")
        report.manual = sum(1 for o in objects if o.conversion_status == "manual")
        return report

    # ── Deploy (views & procedures only — Fabric Warehouse has no UDFs) ──
    def deploy_object(self, client_id: str, object_type: str, schema_name: str, name: str, ddl: str) -> dict:
        if object_type.lower() == "function":
            return {"success": False, "error": "Fabric Warehouse does not support user-defined functions — this object cannot be deployed."}
        try:
            conn = self._fabric_conn(client_id)
            target = self._gold_target(client_id)
        except ValueError as exc:
            return {"success": False, "error": str(exc)}
        if str(target.get("item_type", "")).lower() != "warehouse":
            return {"success": False, "error": "The Gold layer target must be a Fabric Warehouse. Configure it on the Settings page."}
        try:
            server = fabric.get_warehouse_sql_endpoint(conn, target)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "error": f"Could not resolve warehouse endpoint: {exc}"}
        try:
            cx = fabric._warehouse_pyodbc_connect(conn, server, conn.warehouse)  # noqa: SLF001
            try:
                cur = cx.cursor()
                cur.execute(
                    "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ?) "
                    f"EXEC('CREATE SCHEMA [{schema_name}]')", schema_name,
                )
                cur.execute(ddl)
                cx.commit()
                cur.close()
            finally:
                cx.close()
            return {"success": True, "message": f"{object_type.title()} [{schema_name}].[{name}] deployed to the Gold Warehouse."}
        except Exception as exc:  # noqa: BLE001
            logger.error("Fabric SQL object deploy failed: %s", exc)
            return {"success": False, "error": str(exc)}
