"""Dashboard Cart API – aggregated overview of the entire migration pipeline."""

from __future__ import annotations

import logging
from fastapi import APIRouter

router = APIRouter()
logger = logging.getLogger(__name__)


@router.get("/{client_id}/summary")
def dashboard_summary(client_id: str):
    """Aggregate KPIs from all services for the dashboard."""
    from app.services.assessment_service import AssessmentService
    from app.services.data_migration_service import DataMigrationService
    from app.services.scheduler_service import SchedulerService
    from app.services.settings_service import SettingsService
    from app.services.client_service import ClientService
    from app.services.migration_path_service import MigrationPathService

    settings_svc = SettingsService()
    assess_svc = AssessmentService()
    dm_svc = DataMigrationService()
    sched_svc = SchedulerService()
    client_svc = ClientService()
    path_svc = MigrationPathService()

    # Detect active migration path
    try:
        pctx = path_svc.path_context(client_id)
        migration_path = pctx.get("migration_path", "")
        destination_type = pctx.get("destination_type", "")
    except Exception:
        migration_path = ""
        destination_type = ""
    # Any Fabric-destination path (snowflake_to_fabric, synapse_to_fabric,
    # sqlserver_to_fabric, ...) behaves the same way here — derive from the
    # registry's destination_type rather than a hardcoded path key so new
    # Fabric-destination paths automatically get this behavior.
    is_fabric = destination_type == "fabric"

    # Settings
    cfg = settings_svc.get_settings(client_id)
    snowflake_connected = cfg is not None and cfg.account != ""
    warehouses = len(cfg.warehouses) if cfg and cfg.warehouses else 0
    databases = len(cfg.databases) if cfg and cfg.databases else 0
    metadata_enabled = bool(cfg and cfg.metadata_config and cfg.metadata_config.enabled)

    # Assessment – pick first available report
    assess_data = {"score": 0, "tables": 0, "issues": 0, "status": "not_run"}
    from app.services.assessment_service import _reports as assess_reports
    for key, rpt in assess_reports.items():
        if key.startswith(f"{client_id}:"):
            assess_data = {
                "score": round(rpt.readiness_score),
                "tables": rpt.total_tables,
                "issues": len(rpt.unsupported_features),
                "total_rows": rpt.total_rows,
                "total_size_mb": round(rpt.total_size_mb, 2),
                "views": rpt.total_views,
                "procedures": rpt.total_procedures,
                "functions": rpt.total_functions,
                "status": "completed",
            }
            break

    # If no in-memory assessment, derive from source DB or Snowflake metadata.
    # Skipped entirely for the Snowflake→Fabric path — that flow must never
    # open a live connection to the source system just to render the
    # dashboard; it's the main cause of a slow dashboard load when the
    # source DB is unreachable/slow (connection attempts can take 10s+).
    if assess_data["status"] == "not_run" and not is_fabric:
        try:
            client = client_svc.get_client(client_id)
            if client and client.sources:
                from app.engine.source_connector import get_source_connection
                from sqlalchemy import text
                # Match the source configured for this client's active path (sources can
                # accumulate stale entries from other source types after path switches).
                src = next(
                    (s for s in client.sources if s.connection.source_type == client.source_type),
                    client.sources[0],
                )
                engine = get_source_connection(src.connection)
                with engine.connect() as conn:
                    # Count tables
                    result = conn.execute(text(
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE'"
                    ))
                    table_count = result.scalar() or 0

                    # Count views
                    result = conn.execute(text(
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.VIEWS"
                    ))
                    view_count = result.scalar() or 0

                    # Count procedures
                    result = conn.execute(text(
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.ROUTINES WHERE ROUTINE_TYPE='PROCEDURE'"
                    ))
                    proc_count = result.scalar() or 0

                    # Total rows (approximate from sys.partitions)
                    result = conn.execute(text("""
                        SELECT SUM(p.rows) FROM sys.partitions p
                        JOIN sys.tables t ON p.object_id = t.object_id
                        WHERE p.index_id IN (0,1)
                    """))
                    total_rows = int(result.scalar() or 0)

                    if table_count > 0:
                        assess_data = {
                            "score": 85,
                            "tables": table_count,
                            "views": view_count,
                            "procedures": proc_count,
                            "functions": 0,
                            "issues": 0,
                            "total_rows": total_rows,
                            "total_size_mb": 0,
                            "status": "completed",
                        }
                engine.dispose()
        except Exception as e:
            logger.warning("Dashboard assessment from source failed: %s", e)

    # Data Migration runs – first check in-memory, then fall back to Snowflake metadata
    from app.services.data_migration_service import _runs
    runs = [r for rid, r in _runs.items() if r.client_id == client_id]
    total_runs = len(runs)
    completed_runs = sum(1 for r in runs if r.status == "completed")
    failed_runs = sum(1 for r in runs if r.status == "partially_failed")
    running_runs = sum(1 for r in runs if r.status == "running")
    total_rows_migrated = sum(r.migrated_rows for r in runs)

    # If in-memory is empty, pull real stats from Snowflake MIGRATION_METADATA.
    # Only for non-Fabric migration paths — the Snowflake→Fabric path must
    # never open a connection to the source (Snowflake) system just to
    # answer a dashboard stats question; it uses LH_Control (Fabric) via
    # fabric_metrics below instead.
    if total_runs == 0 and not is_fabric:
        try:
            client = client_svc.get_client(client_id)
            if client and client.snowflake_env and client.snowflake_env.account:
                from app.engine.snowflake_connector import get_snowflake_connection
                conn = get_snowflake_connection(client.snowflake_env)
                cur = conn.cursor()
                try:
                    cur.execute("""
                        SELECT 
                            COUNT(DISTINCT RUN_ID) AS TOTAL_RUNS,
                            SUM(CASE WHEN STATUS IN ('completed', 'success', 'COMPLETED', 'SUCCESS') THEN 1 ELSE 0 END) AS COMPLETED_TABLES,
                            SUM(CASE WHEN STATUS IN ('failed', 'FAILED') THEN 1 ELSE 0 END) AS FAILED_TABLES,
                            SUM(ROW_COUNT) AS TOTAL_ROWS,
                            COUNT(*) AS TOTAL_TABLES
                        FROM METACONFIGDB.MIGRATION_METADATA.MIGRATION_METADATA
                    """)
                    row = cur.fetchone()
                    if row:
                        total_runs = int(row[0] or 0)
                        total_tables = int(row[4] or 0)
                        completed_tables = int(row[1] or 0)
                        failed_tables = int(row[2] or 0)
                        total_rows_migrated = int(row[3] or 0)
                        # Derive run-level stats
                        if total_tables > 0 and failed_tables == 0:
                            completed_runs = total_runs
                        elif total_tables > 0 and failed_tables > 0 and completed_tables > 0:
                            completed_runs = max(total_runs - 1, 0)
                            failed_runs = 1
                        elif total_tables > 0 and failed_tables > 0:
                            failed_runs = total_runs
                except Exception as e:
                    logger.warning("Dashboard Snowflake migration stats failed: %s", e)
                finally:
                    cur.close()
                    conn.close()
        except Exception as e:
            logger.warning("Dashboard Snowflake connection failed: %s", e)

    # Scheduler — Fabric paths use the Fabric (LH_Control) scheduler; the
    # legacy scheduler is Snowflake-backed and costs seconds to reach.
    next_schedule = None
    if is_fabric:
        try:
            from app.services.fabric_scheduler_service import FabricSchedulerService
            fschedules = FabricSchedulerService().list_schedules(client_id) or []
        except Exception as exc:  # noqa: BLE001
            logger.warning("Fabric scheduler list failed: %s", exc)
            fschedules = []
        schedules = fschedules
        active_schedules = sum(1 for s in fschedules if s.get("status") == "active")
        paused_schedules = sum(1 for s in fschedules if s.get("status") == "paused")
        upcoming = sorted(
            (s for s in fschedules if s.get("status") == "active" and s.get("next_run_at")),
            key=lambda s: str(s.get("next_run_at")))
        if upcoming:
            next_schedule = {"name": upcoming[0].get("name", ""),
                             "next_run_at": str(upcoming[0].get("next_run_at")),
                             "frequency": upcoming[0].get("frequency", "")}
    else:
        schedules = sched_svc.list_schedules(client_id)
        active_schedules = sum(1 for s in schedules if s.status.value == "active")
        paused_schedules = sum(1 for s in schedules if s.status.value == "paused")
        upcoming = sorted((s for s in schedules if s.status.value == "active" and s.next_run_at),
                          key=lambda s: s.next_run_at)
        if upcoming:
            next_schedule = {"name": getattr(upcoming[0], "name", ""),
                             "next_run_at": upcoming[0].next_run_at.isoformat(),
                             "frequency": str(getattr(upcoming[0], "frequency", "") or "")}

    # ── Fabric metadata metrics (from LH_Control metadata tables) ──
    fabric_metrics = None
    if is_fabric:
        try:
            from app.services.metadata_service import MetadataService, MDT_JOB_RUN, MDT_JOB_RUN_TABLE, MDT_VALIDATION_RESULT
            from app.services.control_store import ControlStore
            _cs = ControlStore(client_svc)
            _meta = MetadataService(client_svc)

            # Each read is several seconds of OneLake I/O — run the three
            # independent reads concurrently instead of back to back.
            from concurrent.futures import ThreadPoolExecutor
            from app.services.control_store import TABLE_JOBS
            with ThreadPoolExecutor(max_workers=4) as pool:
                f_runs = pool.submit(_cs.read_rows, client_id, MDT_JOB_RUN)
                f_tables = pool.submit(_cs.read_rows, client_id, MDT_JOB_RUN_TABLE)
                f_vals = pool.submit(_cs.read_rows, client_id, MDT_VALIDATION_RESULT)
                f_jobs = pool.submit(_cs.read_rows, client_id, TABLE_JOBS)
                job_runs, run_tables, val_results = f_runs.result(), f_tables.result(), f_vals.result()
                table_jobs = f_jobs.result()

            # Job run aggregates
            total_job_runs = len(job_runs)
            runs_success = sum(1 for r in job_runs if r.get("status") == "SUCCESS")
            runs_failed = sum(1 for r in job_runs if r.get("status") == "FAILED")
            runs_partial = sum(1 for r in job_runs if r.get("status") == "PARTIAL_FAILED")
            runs_running = sum(1 for r in job_runs if r.get("status") == "RUNNING")

            total_tables_processed = sum(int(r.get("total_tables") or 0) for r in job_runs)
            total_rows_written = sum(int(r.get("rows_written") or 0) for r in run_tables if r.get("status") == "SUCCESS")

            # Last run info
            last_run = None
            if job_runs:
                sorted_runs = sorted(job_runs, key=lambda r: r.get("started_at", ""), reverse=True)
                lr = sorted_runs[0]
                last_run = {
                    "run_id": lr.get("run_id", ""),
                    "status": lr.get("status", ""),
                    "started_at": lr.get("started_at", ""),
                    "duration_sec": lr.get("duration_sec", 0),
                    "total_tables": lr.get("total_tables", 0),
                }

            # Validation aggregates
            total_validations = len(val_results)
            val_pass = sum(1 for r in val_results if r.get("status") == "pass")
            val_fail = sum(1 for r in val_results if r.get("status") == "fail")

            # Unique validated tables (distinct table_fqn)
            unique_val_tables = len({r.get("table_fqn") for r in val_results if r.get("table_fqn")})

            def _int(v):
                try:
                    return int(v or 0)
                except (TypeError, ValueError):
                    return 0

            # Rows written per run, for the recent-runs list and trend chart
            rows_by_run: dict[str, int] = {}
            for t in run_tables:
                if t.get("status") == "SUCCESS":
                    rid = t.get("run_id", "")
                    rows_by_run[rid] = rows_by_run.get(rid, 0) + _int(t.get("rows_written"))
            runs_desc = sorted(job_runs, key=lambda r: str(r.get("started_at", "")), reverse=True)
            recent_runs = [{
                "run_id": r.get("run_id", ""),
                "status": r.get("status", ""),
                "started_at": str(r.get("started_at", "")),
                "duration_sec": float(r.get("duration_sec") or 0),
                "total_tables": _int(r.get("total_tables")),
                "success_count": _int(r.get("success_count")),
                "failed_count": _int(r.get("failed_count")),
                "rows_written": rows_by_run.get(r.get("run_id", ""), 0),
                "engine": r.get("engine", ""),
            } for r in runs_desc[:12]]

            # Top tables by rows written, and per-layer totals
            per_table: dict[str, dict] = {}
            layers: dict[str, dict] = {}
            for t in run_tables:
                if t.get("status") != "SUCCESS":
                    continue
                name = t.get("target_table") or t.get("source_fqn", "")
                layer = (t.get("layer") or "other").lower()
                rows = _int(t.get("rows_written"))
                e = per_table.setdefault(name, {"table": name, "rows": 0, "loads": 0, "layers": set()})
                e["rows"] += rows
                e["loads"] += 1
                e["layers"].add(layer)
                lv = layers.setdefault(layer, {"layer": layer, "tables": set(), "rows": 0})
                lv["tables"].add(name)
                lv["rows"] += rows
            top_tables = sorted(per_table.values(), key=lambda e: e["rows"], reverse=True)[:6]
            top_tables = [{**e, "layers": sorted(e["layers"])} for e in top_tables]
            layer_order = {"raw": 0, "bronze": 1, "silver": 2, "gold": 3}
            layer_stats = sorted(
                ({"layer": v["layer"], "tables": len(v["tables"]), "rows": v["rows"]} for v in layers.values()),
                key=lambda v: layer_order.get(v["layer"], 9))

            jobs_enabled = [j for j in table_jobs if j.get("enabled") not in (False, "false", "False", 0)]
            load_types: dict[str, int] = {}
            for j in jobs_enabled:
                lt = (j.get("load_type") or "full").lower()
                load_types[lt] = load_types.get(lt, 0) + 1
            job_config = {"total": len(table_jobs), "enabled": len(jobs_enabled), "load_types": load_types}

            fabric_metrics = {
                "job_runs": {
                    "total": total_job_runs,
                    "success": runs_success,
                    "failed": runs_failed,
                    "partial_failed": runs_partial,
                    "running": runs_running,
                    "total_tables_processed": total_tables_processed,
                    "total_rows_written": total_rows_written,
                    "last_run": last_run,
                },
                "validation": {
                    "total": total_validations,
                    "pass": val_pass,
                    "fail": val_fail,
                    "unique_tables": unique_val_tables,
                },
                "recent_runs": recent_runs,
                "top_tables": top_tables,
                "layers": layer_stats,
                "job_config": job_config,
            }
        except Exception as exc:
            logger.warning("Fabric dashboard metrics failed: %s", exc)
            fabric_metrics = {"error": str(exc)}

    # Fabric path: prefer LH_Control-derived migration stats over the
    # in-memory / Snowflake-sourced ones computed above (Fabric-only, never
    # touches the source system).
    if is_fabric and fabric_metrics and not fabric_metrics.get("error"):
        jr = fabric_metrics["job_runs"]
        total_runs = jr["total"]
        completed_runs = jr["success"]
        failed_runs = jr["failed"] + jr["partial_failed"]
        running_runs = jr["running"]
        total_rows_migrated = jr["total_rows_written"]

    # Pipeline stages status (built last so Migration reflects any
    # Fabric-derived override above).
    # Connection status for the ACTIVE path (not always Snowflake).
    fm_ok = bool(is_fabric and fabric_metrics and not fabric_metrics.get("error"))
    try:
        client_cfg = client_svc.get_client(client_id)
    except Exception:  # noqa: BLE001
        client_cfg = None
    source_type = getattr(client_cfg, "source_type", "") if client_cfg else ""
    src_conn = None
    if client_cfg and client_cfg.sources:
        src = next((s for s in client_cfg.sources if s.connection.source_type == source_type), None)
        src_conn = src.connection if src else None
    src_host = (getattr(src_conn, "host", "") or getattr(src_conn, "account", "") or "") if src_conn else ""
    src_configured = bool(src_host) and "your-server" not in src_host and "myserver" not in src_host
    if is_fabric:
        fab_env = getattr(client_cfg, "fabric_env", None) if client_cfg else None
        fab_conn = getattr(fab_env, "connection", None) if fab_env else None
        dest_configured = bool(fab_conn and fab_conn.workspace)
        dest_detail = (fab_conn.workspace if fab_conn else "") or ""
        dest_reachable = fm_ok
    else:
        dest_configured = snowflake_connected
        dest_detail = cfg.account if cfg else ""
        dest_reachable = snowflake_connected
    try:
        ind = (pctx or {}).get("indicator") or {}
    except NameError:
        ind = {}
    connections = {
        "source": {"label": ind.get("source_label", source_type or "Source"),
                   "configured": src_configured,
                   "detail": src_host if src_configured else "Not configured"},
        "destination": {"label": ind.get("dest_label", destination_type or "Destination"),
                        "configured": dest_configured, "reachable": dest_reachable,
                        "detail": dest_detail or "Not configured"},
    }
    platform_ready = dest_reachable if is_fabric else snowflake_connected

    jc = (fabric_metrics or {}).get("job_config") if fm_ok else None
    val_total = (fabric_metrics or {}).get("validation", {}).get("total", 0) if fm_ok else 0
    stages = []
    stages.append({"name": "Settings", "icon": "settings", "status": "done" if (platform_ready or (src_configured and dest_configured)) else "pending", "path": "/settings"})
    stages.append({"name": "Assessment", "icon": "assessment", "status": "done" if assess_data["status"] == "completed" else "pending", "path": "/assessment"})
    stages.append({"name": "Job Config", "icon": "work", "status": "done" if (jc and jc.get("total")) else "pending", "path": "/job-configuration"})
    stages.append({"name": "Scheduler", "icon": "schedule", "status": "done" if len(schedules) > 0 else "pending", "path": "/scheduler"})
    stages.append({"name": "Migration", "icon": "sync_alt", "status": "running" if running_runs > 0 else ("done" if completed_runs > 0 else "pending"), "path": "/data-migration"})
    stages.append({"name": "Validation", "icon": "fact_check", "status": "done" if val_total > 0 else "pending", "path": "/validation"})

    return {
        "snowflake_connected": snowflake_connected,
        "warehouses": warehouses,
        "databases": databases,
        "metadata_enabled": metadata_enabled,
        "migration_path": migration_path,
        "is_fabric": is_fabric,

        "assessment": assess_data,
        "migration": {
            "total_runs": total_runs,
            "completed": completed_runs,
            "failed": failed_runs,
            "running": running_runs,
            "rows_migrated": total_rows_migrated,
        },
        "scheduler": {
            "total": len(schedules),
            "active": active_schedules,
            "paused": paused_schedules,
            "next": next_schedule,
        },
        "connections": connections,
        "platform_ready": platform_ready,
        "stages": stages,
        "fabric_metrics": fabric_metrics,
    }
