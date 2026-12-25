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
    def estimate_sources(self, client_id: str) -> list[dict]:
        names = {"sql_server": "SQL Server", "azure_sql": "Azure SQL", "mysql": "MySQL",
                 "snowflake": "Snowflake", "azure_synapse": "Azure Synapse"}
        cfg = self._clients.get_client(client_id)
        out = []
        for s in (cfg.sources if cfg else []) or []:
            c = s.connection
            st = getattr(c.source_type, "value", str(c.source_type))
            out.append({"source_id": c.source_id, "source_type": st, "database": c.database or "",
                        "label": f"{names.get(st, st)} · {c.database or c.host or c.account or c.source_id}"})
        return out

    def estimate_inventory(self, client_id: str, source_id: Optional[str] = None,
                           source_type: Optional[str] = None, include_all: bool = False) -> dict:
        """Tables the estimator can start from, with the best size we know.

        When the selected source can be read, the list is exactly that source's
        tables with live rows and size; Job Configuration / Assessment only set
        the load type and which tables start ticked. If the source can't be read,
        it falls back to Assessment / Job Configuration / last full run.
        ``include_all`` is accepted for compatibility and no longer changes the list."""
        from app.services import assessment_service, snowflake_assessment_service, synapse_assessment_service  # noqa: PLC0415
        from app.services import source_size_service  # noqa: PLC0415

        tables: dict[str, dict] = {}
        notes: list[str] = []
        sources = self.estimate_sources(client_id)
        src_info = None
        if sources:
            src_info = (next((s for s in sources if s["source_id"] == source_id), None) if source_id else None) \
                or (next((s for s in sources if s["source_type"] == source_type), None) if source_type else None) \
                or sources[0]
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

        live = {"ok": False, "source": src_info, "matched": 0, "added": 0, "missing": [], "method": "", "error": ""}
        if src_info:
            cfg = self._clients.get_client(client_id)
            conn = next(s.connection for s in cfg.sources if s.connection.source_id == src_info["source_id"])
            try:
                stats = source_size_service.table_stats(conn)
                live.update(ok=True, method=stats["method"], elapsed_sec=stats["elapsed_sec"],
                            source_tables=len(stats["tables"]))
                # The list is the selected source's own tables, with live rows and size.
                # Job Configuration / Assessment only decide the load type and which
                # tables start ticked; configured tables the source doesn't have are dropped.
                configured = dict(tables)

                def _uniq(names):
                    seen: dict[str, list] = {}
                    for n in names:
                        seen.setdefault(n.rsplit(".", 1)[-1], []).append(n)
                    return {k: v[0] for k, v in seen.items() if len(v) == 1}
                src_keys = {f"{t['schema']}.{t['table']}".lower() for t in stats["tables"]}
                # Fallback when the configured schema differs from the source's
                # (e.g. renamed on the way in): match on a table name that is unique on both sides.
                cfg_by_name = _uniq(k for k in configured if k not in src_keys)
                src_by_name = _uniq(src_keys)
                live_tables: dict[str, dict] = {}
                used_cfg: set[str] = set()
                for t in stats["tables"]:
                    name = f"{t['schema']}.{t['table']}"
                    key = name.lower()
                    cfg_key = key if key in configured else None
                    if cfg_key is None and src_by_name.get(t["table"].lower()) == key:
                        cfg_key = cfg_by_name.get(t["table"].lower())
                    base = configured.get(cfg_key) if cfg_key else None
                    if base:
                        used_cfg.add(cfg_key)
                        live["matched"] += 1
                    live_tables[key] = {"name": name, "rows": t["rows"], "size_gb": t["size_gb"],
                                        "load_type": (base or {}).get("load_type", "full"),
                                        "has_pk": (base or {}).get("has_pk", True),
                                        "size_source": "source (live)", "configured": bool(base)}
                live["added"] = len(live_tables) - live["matched"]
                live["missing"] = sorted(configured[k]["name"] for k in configured if k not in used_cfg)
                # Start with the configured tables ticked; with none configured, tick everything.
                for row in live_tables.values():
                    row["selected"] = row["configured"] or not live["matched"]
                tables = live_tables
                label = src_info["label"]
                notes.append(f"{len(live_tables)} table(s) in {label}, rows and size read live in "
                             f"{stats['elapsed_sec']}s ({stats['method']}).")
                if live["matched"]:
                    notes.append(f"{live['matched']} of them are in Job Configuration and start ticked.")
                if live["missing"]:
                    notes.append(f"{len(live['missing'])} configured table(s) are not in this source and are left out: "
                                 + ", ".join(live["missing"][:5]) + ("…" if len(live["missing"]) > 5 else ""))
            except Exception as exc:  # noqa: BLE001
                logger.info("Estimator: live size lookup failed for %s: %s", src_info["source_id"], exc)
                msg = str(exc).splitlines()[0][:220] if str(exc) else exc.__class__.__name__
                live["error"] = msg
                notes.append(f"Couldn't read sizes from {src_info['label']}: {msg}")
        elif not tables:
            notes.append("No source is configured — set one up on the Connection page, or use a quick scenario.")

        cal = fabric_cost_estimator.calibrate_from_runs(runs)
        if cal["rows_per_sec"]:
            notes.append(f"Throughput calibrated from {cal['samples']} past table load(s): {cal['rows_per_sec']:,.0f} rows/s.")
        return {"tables": sorted(tables.values(), key=lambda t: -(t["size_gb"] or t["rows"] / 4e6)),
                "calibration": cal, "notes": notes, "catalog": fabric_cost_estimator.catalog(),
                "sources": sources, "live": live}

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
