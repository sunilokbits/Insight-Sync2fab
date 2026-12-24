"""Snowflake → Fabric Cost & Governance service.

Fabric-native counterpart to ``cost_governance_service.py``. Real Fabric
telemetry is limited for a service principal without capacity-admin
access, so this combines:
  * Real capacity/workspace info (Fabric REST, graceful when inaccessible)
  * Real workspace RBAC role assignments (Fabric REST — genuinely available)
  * Migration-cost insights derived from the platform's OWN execution
    history (Data Movement run history) — real, already-collected data
    that doubles as a governance signal (retry rates, failure rates,
    throughput trends) since a true Snowflake-ACCOUNT_USAGE-style credit
    ledger for Fabric capacity requires admin APIs this app does not have.
"""

from __future__ import annotations

import logging
from typing import Optional

from app.engine import fabric_connector as fabric
from app.services import fabric_cost_estimator
from app.services.client_service import ClientService
from app.services.fabric_migration_service import FabricMigrationService
from app.services.fabric_service import FabricService
from app.services import keyvault_service

logger = logging.getLogger(__name__)


class FabricGovernanceService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._movement = FabricMigrationService(self._clients)

    def _fabric_conn(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg or not cfg.fabric_env:
            raise ValueError("No Fabric destination configured. Set it up on the Connection page.")
        try:
            return keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    # ── Capacity / workspace info ──────────────────────────
    def get_capacity_info(self, client_id: str) -> dict:
        try:
            conn = self._fabric_conn(client_id)
        except ValueError as exc:
            return {"success": False, "message": str(exc)}
        return fabric.get_capacity_info(conn)

    # ── RBAC: workspace role assignments ───────────────────
    def get_role_assignments(self, client_id: str) -> dict:
        try:
            conn = self._fabric_conn(client_id)
        except ValueError as exc:
            return {"success": False, "message": str(exc), "assignments": []}
        return fabric.list_role_assignments(conn)

    def add_role_assignment(self, client_id: str, principal_id: str, principal_type: str, role: str) -> dict:
        try:
            conn = self._fabric_conn(client_id)
        except ValueError as exc:
            return {"success": False, "message": str(exc)}
        return fabric.add_role_assignment(conn, principal_id, principal_type, role)

    # ── Migration cost & optimization insights ─────────────
    def get_optimization_insights(self, client_id: str) -> dict:
        """Derive governance/cost insights from Data Movement execution
        history — retry rates, failure rates, throughput, table volume."""
        runs = self._movement.get_movement_runs(client_id)
        insights = []
        if not runs:
            insights.append({
                "category": "no_data", "severity": "info",
                "title": "No Data Movement runs yet",
                "description": "Run Data Movement at least once to generate cost/optimization insights.",
                "recommendation": "Go to Data Movement and execute a run.",
            })
            return {"insights": insights, "runs_analyzed": 0}

        total_runs = len(runs)
        total_rows = sum(r.get("total_rows", 0) for r in runs)
        total_retried = sum(r.get("retried_tables", 0) for r in runs)
        total_failed = sum(r.get("failed_tables", 0) for r in runs)
        avg_throughput = sum(r.get("throughput_rows_per_sec", 0) for r in runs) / total_runs
        success_rate = sum(1 for r in runs if r.get("success")) / total_runs * 100

        if total_retried > 0:
            retry_rate = total_retried / max(sum(r.get("total", 0) for r in runs), 1) * 100
            insights.append({
                "category": "reliability", "severity": "warning" if retry_rate > 10 else "info",
                "title": f"{total_retried} table load(s) required a retry",
                "description": f"Retry rate is {retry_rate:.1f}% across {total_runs} run(s). Frequent retries increase "
                               "wall-clock time and repeated Snowflake warehouse resumes/Fabric writes.",
                "recommendation": "Check Fabric workspace capacity throttling and Snowflake warehouse sizing; "
                                  "consider increasing max_retries backoff or splitting very large tables into batches.",
            })
        if total_failed > 0:
            insights.append({
                "category": "reliability", "severity": "critical",
                "title": f"{total_failed} table load(s) failed",
                "description": "Failed loads leave Bronze/Silver out of sync with the source and should be re-run.",
                "recommendation": "Review the Data Movement execution history for error messages and re-run the affected tables.",
            })
        if avg_throughput and avg_throughput < 500:
            insights.append({
                "category": "performance", "severity": "info",
                "title": f"Average throughput is {avg_throughput:,.0f} rows/sec",
                "description": "Low throughput increases both Snowflake warehouse-active time and Fabric capacity consumption.",
                "recommendation": "Consider a larger Snowflake warehouse for extraction, or batch/parallelize large table loads.",
            })
        if success_rate == 100 and total_retried == 0:
            insights.append({
                "category": "reliability", "severity": "info",
                "title": "All Data Movement runs succeeded with no retries",
                "description": f"{total_runs} run(s), {total_rows:,} total rows moved, 100% success rate.",
                "recommendation": "No action needed. Continue monitoring execution history for regressions.",
            })

        return {
            "insights": insights, "runs_analyzed": total_runs,
            "total_rows_moved": total_rows, "avg_throughput_rows_per_sec": round(avg_throughput, 1),
            "success_rate_pct": round(success_rate, 1),
        }

    # ── FinOps cost advisor ────────────────────────────────
    def estimate_inventory(self, client_id: str) -> dict:
        """Tables the estimator can start from, with the best size we know:
        Assessment (rows + MB), Job Configuration (load type), last full run (rows)."""
        from app.services import assessment_service, snowflake_assessment_service, synapse_assessment_service  # noqa: PLC0415

        tables: dict[str, dict] = {}
        notes: list[str] = []
        prefix = f"{client_id}:"
        for mod in (assessment_service, snowflake_assessment_service, synapse_assessment_service):
            for key, rep in list(getattr(mod, "_reports", {}).items()):
                if not key.startswith(prefix):
                    continue
                for t in rep.tables:
                    name = f"{t.schema_name}.{t.table_name}"
                    tables[name.lower()] = {
                        "name": name, "rows": int(t.row_count or 0),
                        "size_gb": round((t.size_mb or 0) / 1024, 4),
                        "load_type": "incremental" if t.incremental_column else "full",
                        "has_pk": bool(t.pk_columns or t.suggested_pk_columns), "size_source": "assessment"}
        if tables:
            notes.append(f"{len(tables)} table(s) from the latest Assessment.")

        try:
            jobs = FabricService(self._clients).get_table_jobs(client_id) or []
        except Exception as exc:  # noqa: BLE001
            jobs = []
            logger.info("Estimator: table jobs unavailable: %s", exc)
        added = 0
        for j in jobs:
            name = f"{j.get('source_schema') or ''}.{j.get('source_table') or ''}".strip(".")
            if not name:
                continue
            row = tables.setdefault(name.lower(), {"name": name, "rows": 0, "size_gb": 0.0, "load_type": "full",
                                                   "has_pk": True, "size_source": "unknown"})
            if row["size_source"] == "unknown":
                added += 1
            if j.get("load_type") in ("full", "incremental"):
                row["load_type"] = j["load_type"]
            if str(j.get("primary_key") or "").strip():
                row["has_pk"] = True
        if added:
            notes.append(f"{added} {'more ' if len(tables) > added else ''}table(s) from Job Configuration.")

        runs = self._movement.get_movement_runs(client_id)
        for run in runs:  # newest first: keep the latest full-load row count per table
            for r in run.get("results") or []:
                rows = (r.get("bronze") or {}).get("rows") or 0
                src = (r.get("source") or "").split(".")
                name = ".".join(src[-2:]) if len(src) >= 2 else (r.get("table") or "")
                if not name or not rows:
                    continue
                row = tables.setdefault(name.lower(), {"name": name, "rows": 0, "size_gb": 0.0, "load_type": "full",
                                                       "has_pk": True, "size_source": "unknown"})
                if row["size_source"] == "unknown" and run.get("load_type", "full") == "full":
                    row.update(rows=int(rows), size_source="last run")
        cal = fabric_cost_estimator.calibrate_from_runs(runs)
        if cal["rows_per_sec"]:
            notes.append(f"Throughput calibrated from {cal['samples']} past table load(s): {cal['rows_per_sec']:,.0f} rows/s.")
        return {"tables": sorted(tables.values(), key=lambda t: -(t["size_gb"] or t["rows"] / 4e6)),
                "calibration": cal, "notes": notes, "catalog": fabric_cost_estimator.catalog()}

    def estimate_cost(self, client_id: str, tables: list, settings: dict, known_sku: Optional[str] = None) -> dict:
        cal = fabric_cost_estimator.calibrate_from_runs(self._movement.get_movement_runs(client_id))
        return fabric_cost_estimator.estimate(tables, settings, cal, known_sku)

    def get_report(self, client_id: str) -> dict:
        return {
            "client_id": client_id,
            "capacity": self.get_capacity_info(client_id),
            "role_assignments": self.get_role_assignments(client_id),
            "optimization": self.get_optimization_insights(client_id),
        }
