"""Run-ID based metadata tracking for Medallion Job execution.

All three metadata tables live inside LH_Control (the Fabric Delta control
lakehouse) and are created automatically on first use.

Tables
------
metadata_job_run
    One record per Medallion Job execution (single or multi-table).
    Columns: run_id, client_id, status, load_type, build_silver,
             total_tables, success_count, failed_count,
             started_at, completed_at, duration_sec, message

metadata_job_run_table
    One record per *table* within an execution.
    Columns: run_id, client_id, source_fqn, target_table, layer,
             status, rows_read, rows_written, attempts,
             started_at, completed_at, duration_sec, error_message

metadata_validation_result
    One record per validated table within a validation run.
    Columns: run_id, client_id, validation_run_at, table_fqn, target_table,
             validation_type, source_rows, target_rows, row_match,
             source_cols, target_cols, schema_match, status, message
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

from app.engine import fabric_connector as fabric
from app.services.client_service import ClientService
from app.services.control_store import (
    ControlStore,
    METADATA_JOB_RUN as MDT_JOB_RUN,
    METADATA_JOB_RUN_TABLE as MDT_JOB_RUN_TABLE,
    METADATA_VALIDATION_RESULT as MDT_VALIDATION_RESULT,
    CONTROL_LAYER,
)
from app.services import keyvault_service

logger = logging.getLogger(__name__)

METADATA_TABLES = [MDT_JOB_RUN, MDT_JOB_RUN_TABLE, MDT_VALIDATION_RESULT]

# ── Short-TTL read cache ────────────────────────────────────────────
# The Data Migration/Monitoring pages poll job/active every 5-8s for the
# lifetime of the page. Each poll used to trigger a brand-new Delta table
# scan over the network for every metadata table it touches, which — kept
# up continuously while a tab is left open — was measurably slowing down
# the whole site (shared App Service compute). A few seconds of staleness
# is invisible to a human watching a progress bar, so a short cache here
# cuts that load dramatically while keeping the UI feeling live.
_READ_CACHE: dict[tuple, tuple[list[dict], float]] = {}
_READ_CACHE_LOCK = threading.Lock()
_READ_CACHE_TTL = 4.0  # seconds


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _flatten(row: dict) -> dict:
    """JSON-serialise any nested list/dict values so all columns are scalars."""
    out = {}
    for k, v in row.items():
        out[k] = json.dumps(v, default=str) if isinstance(v, (list, dict)) else v
    return out


class MetadataService:
    """Reusable functions for run-id based metadata tracking.

    The service degrades gracefully: every write/read method logs and
    returns a safe empty value instead of raising, so callers do not need
    try/except blocks for the metadata path.
    """

    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._control = ControlStore(self._clients)

    # ── target resolution ────────────────────────────────
    def _resolve_target(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg or not cfg.fabric_env:
            raise ValueError("No Fabric destination configured.")
        lt = (cfg.fabric_env.layer_targets or {}).get(CONTROL_LAYER)
        if not lt or not lt.item_name:
            raise ValueError("LH_Control is not configured. Set it on the Connection page.")
        try:
            fab = keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc
        it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
        return fabric.resolve_item_target(fab, it, lt.item_name), fab

    def _write(self, client_id: str, table: str, rows: list[dict],
               mode: str = "append", merge_keys: Optional[list] = None) -> None:
        """Write rows to a metadata Delta table. Never raises."""
        if not rows or not fabric.DELTALAKE_AVAILABLE:
            return
        try:
            import pyarrow as pa  # noqa: PLC0415
            target, fab = self._resolve_target(client_id)
            pa_table = pa.Table.from_pylist([_flatten(r) for r in rows])
            fabric.write_delta_to_lakehouse(fab, target, table, pa_table,
                                            mode=mode, merge_keys=merge_keys)
        except Exception as exc:  # noqa: BLE001
            logger.info("Metadata write skipped %s.%s: %s", client_id, table, exc)
        finally:
            # Invalidate the read cache so a just-triggered write (e.g. a
            # table finishing, or a run starting) is reflected on the very
            # next poll instead of waiting out the TTL.
            with _READ_CACHE_LOCK:
                _READ_CACHE.pop((client_id, table), None)

    def _read(self, client_id: str, table: str) -> list[dict]:
        """Read all rows from a metadata Delta table. Returns [] on failure.

        Cached for ``_READ_CACHE_TTL`` seconds per (client_id, table) —
        see the module-level comment above ``_READ_CACHE`` for why."""
        cache_key = (client_id, table)
        now = time.monotonic()
        with _READ_CACHE_LOCK:
            cached = _READ_CACHE.get(cache_key)
            if cached and cached[1] > now:
                return cached[0]
        if not fabric.DELTALAKE_AVAILABLE:
            return []
        try:
            target, fab = self._resolve_target(client_id)
            rd = fabric.read_delta_table(fab, target, table)
            rows = rd["df"].to_dict("records") if rd.get("success") else []
        except Exception as exc:  # noqa: BLE001
            logger.info("Metadata read skipped %s.%s: %s", client_id, table, exc)
            rows = []
        with _READ_CACHE_LOCK:
            _READ_CACHE[cache_key] = (rows, now + _READ_CACHE_TTL)
        return rows

    # ── Maintenance ──────────────────────────────────────────
    def compact_tables(self, client_id: str) -> dict:
        """Compact + vacuum all three metadata Delta tables (job_run,
        job_run_table, validation_result). These are written one row at a
        time on every status update with no automatic cleanup, so over a
        long session their transaction logs accumulate many small commits
        — which makes every read progressively (and eventually severely)
        slower, since delta-rs must consult that log on every read. Safe
        to call any time; never raises."""
        results = {}
        for table in METADATA_TABLES:
            try:
                target, fab = self._resolve_target(client_id)
                results[table] = fabric.compact_delta_table(fab, target, table)
            except Exception as exc:  # noqa: BLE001
                results[table] = {"success": False, "message": str(exc)}
            with _READ_CACHE_LOCK:
                _READ_CACHE.pop((client_id, table), None)
        return results

    # ── Table auto-create ───────────────────────────────────
    def create_metadata_tables_if_not_exists(self, client_id: str) -> dict:
        """Idempotently create all metadata tables via ControlStore.init_tables().

        Delegates to ControlStore so that the Settings page ‘Initialize
        Control Tables’ button and this auto-create path always create
        the exact same set of tables from a single source of truth.
        Safe to call at the start of every job run."""
        result = self._control.init_tables(client_id)
        # Filter the returned table dict to only the 3 metadata tables
        all_tables = result.get("tables", {})
        meta_tables = {k: v for k, v in all_tables.items() if k in METADATA_TABLES}
        ok = all(v.get("success") for v in meta_tables.values()) if meta_tables else result.get("success", False)
        return {"success": ok, "tables": meta_tables, "message": result.get("message", "")}

    # ── Run-ID generation ────────────────────────────────
    @staticmethod
    def generate_run_id() -> str:
        """Return a globally unique, human-readable run identifier.

        Format: RUN_yyyyMMdd_HHmmss_<8-hex> — sortable by date, unique
        within a second via the UUID suffix.

        Example: RUN_20260801_143022_a3f9c1b0
        """
        now = datetime.now(timezone.utc)
        return f"RUN_{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"

    # ── job_run ───────────────────────────────────────
    def start_job_run(
        self,
        client_id: str,
        run_id: str,
        total_tables: int,
        load_type: str = "full",
        build_silver: bool = True,
        engine: str = "pandas",
    ) -> None:
        """Insert one RUNNING batch record into job_run.

        ``engine`` records which execution engine ran this job
        ("pandas" | "fabric_spark") so the Live Job Status UI can show it.
        """
        self.create_metadata_tables_if_not_exists(client_id)
        row = {
            "run_id": run_id,
            "client_id": client_id,
            "status": "RUNNING",
            "load_type": load_type,
            "build_silver": build_silver,
            "engine": engine,
            "total_tables": total_tables,
            "success_count": 0,
            "failed_count": 0,
            "started_at": _now_iso(),
            "completed_at": "",
            "duration_sec": 0.0,
            "message": f"Started with {total_tables} table(s).",
        }
        self._write(client_id, MDT_JOB_RUN, [row], mode="append")

    def complete_job_run(
        self,
        client_id: str,
        run_id: str,
        success_count: int,
        failed_count: int,
        started_at: str,
        message: str = "",
        engine: str = "pandas",
    ) -> None:
        """Update job_run with final status, counts, and duration.

        ``engine`` should match the value passed to ``start_job_run`` for
        this run_id (the merge overwrites all columns, so it must be
        re-supplied here rather than assumed to persist automatically).
        """
        now = _now_iso()
        try:
            start_dt = datetime.fromisoformat(started_at.replace("Z", "+00:00")) if started_at else None
            end_dt = datetime.now(timezone.utc)
            duration = round((end_dt - start_dt).total_seconds(), 2) if start_dt else 0.0
        except Exception:  # noqa: BLE001
            duration = 0.0

        total = success_count + failed_count
        if failed_count == 0:
            status = "SUCCESS"
        elif success_count == 0:
            status = "FAILED"
        else:
            status = "PARTIAL_FAILED"

        row = {
            "run_id": run_id,
            "client_id": client_id,
            "status": status,
            "load_type": "",          # preserved from start_job_run
            "build_silver": True,     # preserved from start_job_run
            "engine": engine,
            "total_tables": total,
            "success_count": success_count,
            "failed_count": failed_count,
            "started_at": started_at,
            "completed_at": now,
            "duration_sec": duration,
            "message": message or f"{status}: {success_count}/{total} table(s) succeeded.",
        }
        self._write(client_id, MDT_JOB_RUN, [row], mode="merge", merge_keys=["run_id"])

    # ── job_run_table ───────────────────────────────────
    def start_table_run(
        self,
        client_id: str,
        run_id: str,
        source_fqn: str,
        target_table: str,
        layer: str = "bronze",
    ) -> None:
        """Insert a RUNNING record for one table into job_run_table."""
        row = {
            "run_id": run_id,
            "client_id": client_id,
            "source_fqn": source_fqn,
            "target_table": target_table,
            "layer": layer,
            "status": "RUNNING",
            "rows_read": 0,
            "rows_written": 0,
            "attempts": 1,
            "started_at": _now_iso(),
            "completed_at": "",
            "duration_sec": 0.0,
            "error_message": "",
        }
        self._write(client_id, MDT_JOB_RUN_TABLE, [row], mode="append")

    def complete_table_run(
        self,
        client_id: str,
        run_id: str,
        source_fqn: str,
        status: str,              # "SUCCESS" | "FAILED"
        rows_read: int = 0,
        rows_written: int = 0,
        attempts: int = 1,
        started_at: str = "",
        error_message: str = "",
        layer: str = "bronze",
    ) -> None:
        """Upsert the final status / row counts for one table + layer.

        ``layer`` ("bronze" | "silver") is part of the merge key so a
        Silver-build completion doesn't overwrite the Bronze row for the
        same (run_id, source_fqn) — each layer gets its own tracked record.
        """
        now = _now_iso()
        try:
            start_dt = datetime.fromisoformat(started_at.replace("Z", "+00:00")) if started_at else None
            duration = round((datetime.now(timezone.utc) - start_dt).total_seconds(), 2) if start_dt else 0.0
        except Exception:  # noqa: BLE001
            duration = 0.0

        row = {
            "run_id": run_id,
            "client_id": client_id,
            "source_fqn": source_fqn,
            "target_table": source_fqn.split(".")[-1],
            "layer": layer,
            "status": status,
            "rows_read": rows_read,
            "rows_written": rows_written,
            "attempts": attempts,
            "started_at": started_at,
            "completed_at": now,
            "duration_sec": duration,
            "error_message": error_message or "",
        }
        self._write(client_id, MDT_JOB_RUN_TABLE, [row],
                    mode="merge", merge_keys=["run_id", "source_fqn", "layer"])

    # ── metadata_validation_result ───────────────────────
    def save_validation_result(
        self,
        client_id: str,
        run_id: str,
        validation_run_at: str,
        result_row: dict,
        validation_type: str = "full",
    ) -> None:
        """Upsert a single table's validation result linked to run_id.

        Uses merge on (run_id, table_fqn) instead of a blind append —
        re-running validation for the same run_id + table now replaces
        the previous result instead of accumulating duplicate/stale rows
        that would otherwise linger forever in the Run ID Inspector.
        """
        row = {
            "run_id": run_id,
            "client_id": client_id,
            "validation_run_at": validation_run_at,
            "table_fqn": result_row.get("table", ""),
            "target_table": result_row.get("target", ""),
            "validation_type": validation_type,
            "source_rows": result_row.get("source_rows") or 0,
            "target_rows": result_row.get("target_rows") or 0,
            "row_match": bool(result_row.get("row_match")),
            "source_cols": result_row.get("source_cols") or 0,
            "target_cols": result_row.get("target_cols") or 0,
            "schema_match": result_row.get("schema_match") if result_row.get("schema_match") is not None else True,
            "status": result_row.get("status", "pass"),
            "message": result_row.get("message", ""),
        }
        self._write(client_id, MDT_VALIDATION_RESULT, [row],
                    mode="merge", merge_keys=["run_id", "table_fqn"])


    # ── Queries ──────────────────────────────────────────
    def get_recent_run_ids(self, client_id: str, limit: int = 50) -> list[dict]:
        """Return recent job runs ordered by latest execution.

        Each item: {run_id, status, load_type, total_tables, success_count,
                    failed_count, started_at, completed_at, duration_sec, message}
        """
        rows = self._read(client_id, MDT_JOB_RUN)
        rows = [r for r in rows if r.get("client_id") == client_id or not r.get("client_id")]
        rows.sort(key=lambda r: r.get("started_at", ""), reverse=True)
        return rows[:limit]

    def get_run_tables(self, client_id: str, run_id: str) -> list[dict]:
        """Return all table execution records for a given run_id."""
        rows = self._read(client_id, MDT_JOB_RUN_TABLE)
        return [r for r in rows if r.get("run_id") == run_id]

    def get_validation_results_by_run_id(
        self, client_id: str, run_id: str
    ) -> list[dict]:
        """Return validation results linked to run_id, restricted to tables
        that were actually part of that run's table execution.

        Validation can be re-run multiple times against the same run_id
        with a different table selection each time; without this filter,
        a validation result recorded for a table that isn't part of this
        run's own job_run_table execution (e.g. a table selected by
        mistake, or from an earlier/different table selection) would
        still show up here and be wrongly attributed to this run.
        """
        rows = self._read(client_id, MDT_VALIDATION_RESULT)
        rows = [r for r in rows if r.get("run_id") == run_id]
        run_tables = self.get_run_tables(client_id, run_id)
        if run_tables:
            valid_fqns = {r.get("source_fqn", "").upper() for r in run_tables if r.get("source_fqn")}
            rows = [r for r in rows if (r.get("table_fqn") or "").upper() in valid_fqns]
        return rows

    def get_run_summary(self, client_id: str, run_id: str) -> dict:
        """Aggregate view for one run: batch summary + table list + validation results."""
        all_runs = self._read(client_id, MDT_JOB_RUN)
        batch = next((r for r in all_runs if r.get("run_id") == run_id), {})
        tables = self.get_run_tables(client_id, run_id)
        validations = self.get_validation_results_by_run_id(client_id, run_id)
        return {
            "run_id": run_id,
            "batch": batch,
            "tables": tables,
            "validations": validations,
        }
