"""Snowflake → Fabric validation / reconciliation service.

Compares each migrated table between the Snowflake source and the Fabric
target (Lakehouse Parquet or Warehouse table):
  * Row count reconciliation
  * Schema (column-count / column-name) comparison

Run results, validation plans, and history are persisted ONLY to
LH_Control's Fabric Delta metadata tables (VALIDATION_HISTORY,
VALIDATION_PLANS, metadata_validation_result) — there is no local JSON
cache anywhere in this service. This means: (a) results survive across
app restarts / multiple servers, (b) a "Clean All Data" wipe is reflected
immediately with no stale local file left behind, and (c) the Validation
cart's history/plans are always exactly what's in Fabric.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

from app.engine import snowflake_source_connector as sfsrc
from app.engine import synapse_source_connector as synsrc
from app.engine import fabric_connector as fabric
from app.models.source_model import SourceType
from app.services.client_service import ClientService
from app.services.control_store import (
    ControlStore, VALIDATION_PLANS as _VALIDATION_PLANS, VALIDATION_HISTORY as _VALIDATION_HISTORY,
)
from app.services.metadata_service import MetadataService
from app.services import keyvault_service

logger = logging.getLogger(__name__)

VALIDATION_TYPES = ("full", "row_count", "schema")

_ANALYTICS_SOURCE_TYPES = (SourceType.SNOWFLAKE, SourceType.AZURE_SYNAPSE, SourceType.SQL_SERVER, SourceType.AZURE_SQL)
_SOURCE_CONNECTORS = {
    SourceType.SNOWFLAKE: sfsrc,
    SourceType.AZURE_SYNAPSE: synsrc,
    SourceType.SQL_SERVER: synsrc,
    SourceType.AZURE_SQL: synsrc,
}


def _qualify_table(conn, db: str, sch: str, tbl: str) -> str:
    if conn.source_type == SourceType.SNOWFLAKE:
        return f'"{db}"."{sch}"."{tbl}"'
    return f"[{sch}].[{tbl}]"


class FabricValidationService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._control = ControlStore(self._clients)
        self._meta = MetadataService(self._clients)

    # ── config resolution ────────────────────────────────
    def _cfg(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        return cfg

    def _source_conn(self, client_id: str):
        """Resolve the active analytics source (Snowflake or Azure Synapse)."""
        cfg = self._cfg(client_id)
        src = next(
            (s for s in cfg.sources if s.connection.source_type == cfg.source_type
             and s.connection.source_type in _ANALYTICS_SOURCE_TYPES),
            None,
        ) or next(
            (s for s in cfg.sources if s.connection.source_type in _ANALYTICS_SOURCE_TYPES),
            None,
        )
        if not src:
            raise ValueError("No Snowflake, Azure Synapse, SQL Server or Azure SQL source configured. Set it up on the Connection page.")
        return src.connection

    _snowflake_conn = _source_conn  # back-compat alias

    def _fabric_conn(self, client_id: str):
        cfg = self._cfg(client_id)
        if not cfg.fabric_env:
            raise ValueError("No Fabric destination configured. Set it up on the Connection page.")
        try:
            return keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    # ── ground-truth "what's actually migrated" lookup ────
    def list_migrated_tables(self, client_id: str) -> list[str]:
        """Return the upper-cased table names that genuinely exist right
        now in the Fabric Bronze layer (a live directory listing of the
        Bronze Lakehouse's Tables/ area — not a run-history record, so it
        can't go stale after a "Clean All Data" wipe or a partial re-run).

        Used to restrict the Validation cart's table picker so a user
        can't select — and then get a confusing "Target Delta table not
        found" error for — a source table that was never migrated, or
        was migrated once and then wiped.
        """
        cfg = self._cfg(client_id)
        env = cfg.fabric_env
        if not env:
            return []
        bronze_lt = (env.layer_targets or {}).get("bronze")
        if not bronze_lt or not bronze_lt.item_name:
            return []
        try:
            conn = keyvault_service.resolve_fabric_connection_secret(client_id, env.connection)
            it = bronze_lt.item_type.value if hasattr(bronze_lt.item_type, "value") else str(bronze_lt.item_type)
            target = fabric.resolve_item_target(conn, it, bronze_lt.item_name)
            listed = fabric.list_lakehouse_tables(conn, target)
        except Exception as exc:  # noqa: BLE001
            logger.info("list_migrated_tables failed for %s: %s", client_id, exc)
            return []
        if not listed.get("success"):
            return []
        return sorted({t.upper() for t in (listed.get("tables") or [])})

    # ── history store (LH_Control.VALIDATION_HISTORY is the ONLY source
    #    of truth — no local JSON cache) ───────────────────────────────
    def _append_history(self, client_id: str, record: dict) -> None:
        result = self._control.write_rows(client_id, _VALIDATION_HISTORY, [record], mode="append")
        if not result.get("success"):
            logger.warning("Could not persist validation history to LH_Control for %s: %s",
                           client_id, result.get("message"))

    def history(self, client_id: str, date_from: Optional[str] = None, date_to: Optional[str] = None) -> list[dict]:
        # LH_Control.VALIDATION_HISTORY is the only source of truth — no
        # local JSON cache is read or merged in, so history always
        # reflects exactly what's in Fabric (including being empty right
        # after "Clean All Data").
        records = self._control.read_rows(client_id, _VALIDATION_HISTORY, json_cols={"results"})
        records.sort(key=lambda r: r.get("run_at") or "", reverse=True)

        if date_from:
            records = [r for r in records if r.get("run_at", "")[:10] >= date_from]
        if date_to:
            records = [r for r in records if r.get("run_at", "")[:10] <= date_to]
        return records

    def delete_history_run(self, client_id: str, run_at: str) -> bool:
        """Remove a single validation history record, matched by its exact
        ``run_at`` timestamp (the closest thing to a unique key — older
        records predate run_id tracking and have ``run_id == ""``).

        Deletes require a full overwrite of VALIDATION_HISTORY (merge/
        upsert can't remove a row), so this rewrites the whole table with
        the matching record(s) excluded.
        """
        records = self._control.read_rows(client_id, _VALIDATION_HISTORY, json_cols={"results"})
        remaining = [r for r in records if r.get("run_at") != run_at]
        if len(remaining) == len(records):
            return False
        self._control.write_rows(client_id, _VALIDATION_HISTORY, remaining, mode="overwrite")
        return True

    # ── Validation Plans (named, reusable table selections) — also
    #    LH_Control-only, no local JSON cache ──────────────────────
    def _save_plans(self, client_id: str, plans: list[dict]) -> None:
        result = self._control.write_rows(client_id, _VALIDATION_PLANS, plans, mode="merge", merge_keys=["plan_id"])
        if not result.get("success"):
            logger.warning("Could not persist validation plans to LH_Control for %s: %s",
                           client_id, result.get("message"))

    def list_plans(self, client_id: str) -> list[dict]:
        return self._control.read_rows(client_id, _VALIDATION_PLANS, json_cols={"tables"})

    def create_plan(self, client_id: str, name: str, tables: list[dict]) -> dict:
        plans = self.list_plans(client_id)
        plan = {
            "plan_id": uuid.uuid4().hex[:10], "name": name, "tables": tables,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        plans.insert(0, plan)
        self._save_plans(client_id, plans)
        return plan

    def delete_plan(self, client_id: str, plan_id: str) -> bool:
        plans = self.list_plans(client_id)
        remaining = [p for p in plans if p["plan_id"] != plan_id]
        if len(remaining) == len(plans):
            return False
        # Deletes need a full overwrite: merge/upsert (used for create/update)
        # can't remove a row.
        self._control.write_rows(client_id, _VALIDATION_PLANS, remaining, mode="overwrite")
        return True

    # ── source count helper (dialect-abstracted) ──────────
    def _source_count(self, conn, db, sch, tbl) -> int:
        q = f"SELECT COUNT(*) FROM {_qualify_table(conn, db, sch, tbl)}"
        if conn.source_type == SourceType.SNOWFLAKE:
            c = sfsrc.get_snowflake_source_connection(conn)
            try:
                cur = c.cursor()
                cur.execute(q)
                return int(cur.fetchone()[0])
            finally:
                c.close()
        else:
            from app.engine.source_connector import get_source_connection
            from sqlalchemy import text
            engine = get_source_connection(conn)
            try:
                with engine.connect() as db_conn:
                    return int(db_conn.execute(text(q)).scalar())
            finally:
                engine.dispose()

    # ── run ──────────────────────────────────────────────
    def run(
        self,
        client_id: str,
        items: list[dict],
        validation_type: str = "full",
        sample_pct: int = 100,
        run_at: Optional[str] = None,
        run_id: Optional[str] = None,
    ) -> dict:
        vtype = validation_type if validation_type in VALIDATION_TYPES else "full"
        try:
            sconn = self._source_conn(client_id)
            fconn = self._fabric_conn(client_id)
        except ValueError as exc:
            return {"success": False, "message": str(exc), "results": []}

        # Prefer the medallion Bronze layer target (Delta tables) when configured;
        # otherwise fall back to the single flat connection target.
        cfg = self._cfg(client_id)
        env = cfg.fabric_env
        bronze_lt = (env.layer_targets or {}).get("bronze") if env else None
        use_delta = False
        try:
            if bronze_lt and bronze_lt.item_name:
                it = bronze_lt.item_type.value if hasattr(bronze_lt.item_type, "value") else str(bronze_lt.item_type)
                target = fabric.resolve_item_target(fconn, it, bronze_lt.item_name)
                use_delta = it == "lakehouse"
                target_schema = bronze_lt.target_schema
            else:
                target = fabric.resolve_target(fconn)
                target_schema = fconn.target_schema
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": f"Could not resolve Fabric target: {exc}", "results": []}

        is_warehouse = str(target.get("item_type", "")).lower() == "warehouse"
        results = []

        for it in items:
            db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
            row = {
                "table": f"{db}.{sch}.{tbl}", "target": f"{target_schema}.{tbl}",
                "source_rows": None, "target_rows": None, "row_match": None,
                "source_cols": None, "target_cols": None, "schema_match": None,
                "status": "error", "message": "",
            }
            try:
                # Source side
                connector = _SOURCE_CONNECTORS[sconn.source_type]
                src_cols = [c["column_name"] for c in connector.get_table_columns(sconn, db, sch, tbl)]
                row["source_cols"] = len(src_cols)

                # Target side
                if is_warehouse:
                    stats = fabric.warehouse_table_stats(fconn, target_schema, tbl, target=target)
                elif use_delta:
                    stats = fabric.delta_table_stats(fconn, target, tbl)
                else:
                    stats = fabric.read_onelake_parquet_meta(fconn, f"{target_schema}/{tbl}.parquet", target=target)

                if not stats.get("success"):
                    row["status"] = "error"
                    row["message"] = stats.get("message", "Target not readable")
                    results.append(row)
                    continue

                row["target_cols"] = len(stats["columns"])

                # Schema comparison. Bronze adds audit columns (prefixed "_"),
                # so require every SOURCE column to be present in the target
                # (subset) rather than exact equality.
                if vtype in ("full", "schema"):
                    tgt_set = {c.upper() for c in stats["columns"]}
                    src_set = {c.upper() for c in src_cols}
                    row["schema_match"] = src_set.issubset(tgt_set)

                # Row-count comparison
                if vtype in ("full", "row_count"):
                    src_n = self._source_count(sconn, db, sch, tbl)
                    row["source_rows"] = src_n
                    row["target_rows"] = stats["num_rows"]
                    row["row_match"] = (src_n == stats["num_rows"])

                checks = [c for c in (row["row_match"], row["schema_match"]) if c is not None]
                passed = all(checks) if checks else False
                row["status"] = "pass" if passed else "mismatch"
                bits = []
                if row["row_match"] is not None:
                    bits.append(f"rows {row['source_rows']:,} vs {row['target_rows']:,}")
                if row["schema_match"] is not None:
                    bits.append(f"schema {row['source_cols']} vs {row['target_cols']} cols")
                row["message"] = "; ".join(bits) or "no checks selected"
            except Exception as exc:  # noqa: BLE001
                row["status"] = "error"
                row["message"] = str(exc)
                logger.warning("Validation failed for %s.%s.%s: %s", db, sch, tbl, exc)
            results.append(row)

        val_run_at = run_at or datetime.now(timezone.utc).isoformat()
        passed = sum(1 for r in results if r["status"] == "pass")
        summary = {
            "run_id": run_id or "",
            "run_at": val_run_at,
            "validation_type": vtype,
            "sample_pct": sample_pct,
            "total": len(results),
            "passed": passed,
            "mismatched": sum(1 for r in results if r["status"] == "mismatch"),
            "errors": sum(1 for r in results if r["status"] == "error"),
            "success": bool(results) and passed == len(results),
            "results": results,
        }

        # ── metadata: persist per-table validation results ──
        if run_id:
            for r in results:
                self._meta.save_validation_result(client_id, run_id, val_run_at, r, vtype)

        self._append_history(client_id, summary)
        summary["message"] = f"{passed}/{len(results)} table(s) passed validation."
        return summary
