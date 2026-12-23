"""Monitoring Service – dashboards, real-time jobs, Snowflake activity, alerts."""

from __future__ import annotations

import logging
from datetime import datetime, timezone, timedelta
from typing import List, Optional

from app.models.monitoring_model import (
    MonitoringDashboard,
    JobLogEntry,
    JobSummary,
    AlertConfig,
    AuditEntry,
    LogLevel,
)
from app.services.client_service import ClientService
from app.engine.snowflake_connector import get_snowflake_connection

logger = logging.getLogger(__name__)
_client_svc = ClientService()

# In-memory stores
_logs: dict[str, list[JobLogEntry]] = {}
_alerts: dict[str, AlertConfig] = {}
_audit: dict[str, list[AuditEntry]] = {}


class MonitoringService:
    # ═══════ Dashboard (aggregated) ═══════
    def get_dashboard(self, client_id: str) -> dict:
        return {
            "active_jobs": self._get_active_jobs(client_id),
            "recent_logs": [l.dict() for l in self.get_logs(client_id, limit=20)],
            "alerts_config": [_alerts[client_id].dict()] if client_id in _alerts else [],
        }

    # ═══════ Migration Jobs from in-memory + Snowflake ═══════
    def _get_active_jobs(self, client_id: str) -> list[dict]:
        """Get migration jobs from in-memory _runs."""
        from app.services.data_migration_service import _runs
        jobs = []
        for rid, run in _runs.items():
            if run.client_id != client_id:
                continue
            completed = sum(1 for j in run.jobs if j.status.value in ("completed", "done"))
            failed = sum(1 for j in run.jobs if j.status.value == "failed")
            running = sum(1 for j in run.jobs if j.status.value in ("running", "in_progress"))
            total_rows = sum(getattr(j, 'rows_migrated', 0) or 0 for j in run.jobs)
            jobs.append({
                "run_id": rid,
                "status": run.status.value if hasattr(run.status, 'value') else str(run.status),
                "started_at": str(run.started_at) if run.started_at else "",
                "completed_at": str(run.completed_at) if run.completed_at else "",
                "total_tables": len(run.jobs),
                "completed_tables": completed,
                "failed_tables": failed,
                "running_tables": running,
                "rows_migrated": total_rows,
            })
        return sorted(jobs, key=lambda x: x.get("started_at", ""), reverse=True)

    # ═══════ Snowflake Activity (QUERY_HISTORY) ═══════
    def get_snowflake_activity(self, client_id: str, hours: int = 24) -> dict:
        """Get recent Snowflake query activity, warehouse states, and user sessions."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.snowflake_env.account:
            return {"error": "Snowflake not configured", "queries": [], "warehouses": [], "users": [], "stats": {}}

        result = {"queries": [], "warehouses": [], "users": [], "stats": {}}
        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()

            # 1. Recent queries
            try:
                cur.execute(f"""
                    SELECT QUERY_ID, QUERY_TYPE, QUERY_TEXT, USER_NAME,
                           WAREHOUSE_NAME, EXECUTION_STATUS, 
                           EXECUTION_TIME/1000 AS EXEC_SECS,
                           ROWS_PRODUCED, BYTES_SCANNED,
                           START_TIME, END_TIME, ERROR_MESSAGE
                    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
                    WHERE START_TIME >= DATEADD(HOUR, -{hours}, CURRENT_TIMESTAMP())
                    ORDER BY START_TIME DESC
                    LIMIT 50
                """)
                for row in cur:
                    result["queries"].append({
                        "query_id": row[0],
                        "query_type": row[1],
                        "query_text": (row[2] or "")[:150],
                        "user": row[3],
                        "warehouse": row[4],
                        "status": row[5],
                        "exec_secs": round(float(row[6] or 0), 2),
                        "rows_produced": int(row[7] or 0),
                        "bytes_scanned": int(row[8] or 0),
                        "start_time": str(row[9]) if row[9] else "",
                        "end_time": str(row[10]) if row[10] else "",
                        "error_message": row[11] or "",
                    })
            except Exception as e:
                logger.warning("Query history failed: %s", e)

            # 2. Warehouse states
            try:
                cur.execute("SHOW WAREHOUSES")
                cols = [desc[0] for desc in cur.description] if cur.description else []
                for row in cur:
                    rd = dict(zip(cols, row))
                    result["warehouses"].append({
                        "name": rd.get("name", ""),
                        "state": rd.get("state", ""),
                        "size": rd.get("size", ""),
                        "type": rd.get("type", ""),
                        "running_queries": int(rd.get("running", 0) or 0),
                        "queued_queries": int(rd.get("queued", 0) or 0),
                        "auto_suspend": int(rd.get("auto_suspend", 0) or 0),
                    })
            except Exception as e:
                logger.warning("Warehouse status failed: %s", e)

            # 3. Active user sessions (recent users)
            try:
                cur.execute(f"""
                    SELECT USER_NAME, COUNT(*) AS QRY_COUNT,
                           SUM(EXECUTION_TIME)/1000 AS TOTAL_SECS,
                           MAX(START_TIME) AS LAST_ACTIVE
                    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
                    WHERE START_TIME >= DATEADD(HOUR, -{hours}, CURRENT_TIMESTAMP())
                    GROUP BY USER_NAME
                    ORDER BY QRY_COUNT DESC
                    LIMIT 10
                """)
                for row in cur:
                    result["users"].append({
                        "user": row[0],
                        "query_count": int(row[1] or 0),
                        "total_secs": round(float(row[2] or 0), 1),
                        "last_active": str(row[3]) if row[3] else "",
                    })
            except Exception as e:
                logger.warning("User sessions failed: %s", e)

            # 4. Stats summary
            try:
                cur.execute(f"""
                    SELECT COUNT(*) AS TOTAL,
                           SUM(CASE WHEN EXECUTION_STATUS = 'SUCCESS' THEN 1 ELSE 0 END) AS SUCCESS,
                           SUM(CASE WHEN EXECUTION_STATUS = 'FAIL' THEN 1 ELSE 0 END) AS FAILED,
                           AVG(EXECUTION_TIME)/1000 AS AVG_EXEC,
                           SUM(BYTES_SCANNED) AS TOTAL_BYTES,
                           SUM(ROWS_PRODUCED) AS TOTAL_ROWS
                    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
                    WHERE START_TIME >= DATEADD(HOUR, -{hours}, CURRENT_TIMESTAMP())
                """)
                row = cur.fetchone()
                if row:
                    result["stats"] = {
                        "total_queries": int(row[0] or 0),
                        "successful": int(row[1] or 0),
                        "failed": int(row[2] or 0),
                        "avg_exec_secs": round(float(row[3] or 0), 2),
                        "total_bytes_scanned": int(row[4] or 0),
                        "total_rows_produced": int(row[5] or 0),
                    }
            except Exception as e:
                logger.warning("Stats summary failed: %s", e)

            cur.close()
            conn.close()
        except Exception as exc:
            logger.warning("Snowflake activity query failed: %s", exc)
            result["error"] = str(exc)

        return result

    # ═══════ Migration History ═══════
    def get_migration_history(self, client_id: str, limit: int = 50) -> list[dict]:
        """Read migration records for the Monitoring cart.

        Fabric-only: for clients configured with a Fabric destination this
        reads LH_Control's metadata_job_run / metadata_job_run_table
        tables (never opens a connection to the source Snowflake system).
        Falls back to the legacy Snowflake METACONFIGDB.MIGRATION_METADATA
        table only for clients that have no Fabric destination configured
        at all.
        """
        client = _client_svc.get_client(client_id)
        if not client:
            return []

        if client.fabric_env:
            return self._get_migration_history_fabric(client_id, limit)

        if not client.snowflake_env or not client.snowflake_env.account:
            return []

        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            records = []
            try:
                cur.execute(f"""
                    SELECT SOURCE_SCHEMA, SOURCE_TABLE, TARGET_TABLE,
                           RAW_SCHEMA, BRONZE_SCHEMA, SILVER_SCHEMA,
                           ROW_COUNT, STATUS, LAST_MIGRATED, RUN_ID,
                           MODE, WATERMARK_COLUMN, WATERMARK_VALUE
                    FROM METACONFIGDB.MIGRATION_METADATA.MIGRATION_METADATA
                    ORDER BY LAST_MIGRATED DESC
                    LIMIT {limit}
                """)
                for row in cur:
                    records.append({
                        "source_schema": row[0],
                        "source_table": row[1],
                        "target_table": row[2],
                        "raw_schema": row[3],
                        "bronze_schema": row[4],
                        "silver_schema": row[5],
                        "row_count": int(row[6] or 0),
                        "status": row[7],
                        "last_migrated": str(row[8]) if row[8] else "",
                        "run_id": row[9] or "",
                        "mode": row[10] or "full",
                        "watermark_column": row[11] or "",
                        "watermark_value": str(row[12]) if row[12] else "",
                    })
            except Exception as e:
                logger.warning("Migration history query failed: %s", e)

            cur.close()
            conn.close()
            return records
        except Exception as exc:
            logger.warning("Migration history connection failed: %s", exc)
            return []

    def _get_migration_history_fabric(self, client_id: str, limit: int) -> list[dict]:
        """Fabric-only migration history, sourced from the unified
        metadata_job_run / metadata_job_run_table tables (LH_Control) —
        the same tables the Run ID Inspector reads and that BOTH the
        pandas and Fabric Spark engines write to.

        Deliberately does NOT read the separate legacy
        MOVEMENT_RUN_HISTORY table: that table is only ever written by
        the older pandas ``run_data_movement`` path, so runs executed via
        the Fabric Spark engine never appear there, and — being a
        different table from job_run/job_run_table — it is not
        guaranteed to be reset in lockstep with them (e.g. after a
        "Clean All Data" + re-migrate), which previously caused this
        panel to show stale entries alongside a Run ID Inspector that
        showed different, currently-accurate data for the same client.
        """
        from app.services.metadata_service import MetadataService

        meta = MetadataService(_client_svc)
        job_runs = {r.get("run_id"): r for r in meta.get_recent_run_ids(client_id, limit=limit)}

        # Pull table rows for each recent run and flatten to one record per
        # (run_id, table), newest run first — matching the previous panel shape.
        records: list[dict] = []
        for run_id, run in sorted(job_runs.items(), key=lambda kv: kv[1].get("started_at") or "", reverse=True):
            for t in meta.get_run_tables(client_id, run_id):
                src = (t.get("source_fqn") or "").strip()
                parts = src.split(".")
                schema = parts[-2] if len(parts) >= 2 else ""
                table = parts[-1] if parts else ""
                records.append({
                    "source_schema": schema,
                    "source_table": table,
                    "target_table": t.get("target_table") or table,
                    "raw_schema": "",
                    "bronze_schema": t.get("layer") or "bronze",
                    "silver_schema": "",
                    "row_count": int(t.get("rows_written") or t.get("rows_read") or 0),
                    "status": t.get("status") or "",
                    "last_migrated": t.get("completed_at") or run.get("started_at") or "",
                    "run_id": run_id,
                    "mode": run.get("load_type") or "full",
                    "watermark_column": "",
                    "watermark_value": "",
                })
                if len(records) >= limit:
                    return records
        return records

    # ═══════ System Health ═══════
    def get_system_health(self, client_id: str) -> dict:
        """Check connectivity and basic health indicators."""
        health = {
            "snowflake_connected": False,
            "source_connected": False,
            "warehouses_active": 0,
            "warehouses_suspended": 0,
            "metadata_tables_exist": False,
        }

        client = _client_svc.get_client(client_id)
        if not client:
            return health

        # Snowflake connectivity
        if client.snowflake_env and client.snowflake_env.account:
            try:
                conn = get_snowflake_connection(client.snowflake_env)
                cur = conn.cursor()
                cur.execute("SELECT CURRENT_TIMESTAMP()")
                cur.fetchone()
                health["snowflake_connected"] = True

                # Check warehouse states
                try:
                    cur.execute("SHOW WAREHOUSES")
                    cols = [desc[0] for desc in cur.description] if cur.description else []
                    for row in cur:
                        rd = dict(zip(cols, row))
                        state = (rd.get("state", "") or "").upper()
                        if state == "STARTED":
                            health["warehouses_active"] += 1
                        else:
                            health["warehouses_suspended"] += 1
                except:
                    pass

                # Check metadata table — Fabric-only when a Fabric
                # destination is configured (never queries the source
                # Snowflake system for this); falls back to the legacy
                # Snowflake metadata-table check otherwise.
                if client.fabric_env:
                    try:
                        from app.services.control_store import ControlStore
                        st = ControlStore(_client_svc).status(client_id)
                        health["metadata_tables_exist"] = bool(st.get("configured"))
                        health["metadata_rows"] = sum(1 for v in st.get("tables", {}).values() if v)
                    except Exception:
                        pass
                else:
                    try:
                        cur.execute("SELECT COUNT(*) FROM METACONFIGDB.MIGRATION_METADATA.MIGRATION_METADATA")
                        row = cur.fetchone()
                        health["metadata_tables_exist"] = True
                        health["metadata_rows"] = int(row[0] or 0)
                    except:
                        pass

                cur.close()
                conn.close()
            except Exception as e:
                logger.warning("Health check Snowflake failed: %s", e)

        # Source connectivity
        if client.sources:
            try:
                from app.engine.source_connector import get_source_connection
                from sqlalchemy import text
                # Match the source configured for this client's active path (sources can
                # accumulate stale entries from other source types after path switches).
                src = next(
                    (s for s in client.sources if s.connection.source_type == client.source_type),
                    client.sources[0],
                )
                if src:
                    engine = get_source_connection(src.connection)
                    with engine.connect() as conn:
                        conn.execute(text("SELECT 1"))
                    health["source_connected"] = True
                    engine.dispose()
            except Exception as e:
                logger.warning("Health check source failed: %s", e)

        return health

    # ═══════ Logs ═══════
    def get_logs(
        self,
        client_id: str,
        plan_id: Optional[str] = None,
        level: Optional[str] = None,
        limit: int = 100,
    ) -> List[JobLogEntry]:
        logs = _logs.get(client_id, [])
        if plan_id:
            logs = [l for l in logs if l.task_id == plan_id]
        if level and level != "all":
            logs = [l for l in logs if l.level.value == level]
        return logs[-limit:]

    def add_log(self, client_id: str, entry: JobLogEntry):
        _logs.setdefault(client_id, []).append(entry)
        # Keep max 500 logs in memory
        if len(_logs[client_id]) > 500:
            _logs[client_id] = _logs[client_id][-500:]

    # ═══════ Alerts ═══════
    def update_alert_config(self, client_id: str, config: AlertConfig) -> AlertConfig:
        _alerts[client_id] = config
        return config

    def get_alert_config(self, client_id: str) -> Optional[AlertConfig]:
        return _alerts.get(client_id)

    def send_test_alert(self, client_id: str) -> dict:
        config = _alerts.get(client_id)
        if not config:
            return {"status": "error", "message": "No alert config saved yet"}
        logger.info("Test alert sent for client %s via %s", client_id, config.channel)
        return {"status": "sent", "channel": config.channel.value, "message": "Test alert triggered"}

    # ═══════ Audit ═══════
    def add_audit(self, client_id: str, entry: AuditEntry):
        _audit.setdefault(client_id, []).append(entry)

    def get_audit(self, client_id: str, limit: int = 50) -> list:
        entries = _audit.get(client_id, [])
        return [e.dict() for e in entries[-limit:]]
