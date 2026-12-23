"""LH_Control – dedicated Fabric Lakehouse acting as the durable metadata
store for Job Configuration, watermarks, schedules, and validation state.

Mirrors the Snowflake-side control schema (``METACONFIGDB.MIGRATION_METADATA``
used by ``scheduler_service.py`` / ``data_migration_service.py``) but lands
in Fabric as Delta tables instead, reusing the same
``fabric_connector.write_delta_to_lakehouse`` / ``read_delta_table`` helpers
already used for the Bronze layer.

LH_Control is the primary source of truth. Local per-client JSON files
(``MIGRATION_STORE_DIR``) remain only as a startup/cache fallback — used
when the control lakehouse is unreachable or not yet configured, so the
app keeps working exactly as before if a client hasn't set up LH_Control.
"""

from __future__ import annotations

import copy
import json
import logging
import threading
import time
from typing import Optional

from app.engine import fabric_connector as fabric
from app.services.client_service import ClientService
from app.services.connection_config_service import ConnectionConfigService
from app.services import keyvault_service

logger = logging.getLogger(__name__)

# ── Short-lived read cache ───────────────────────────────────────────
# A LH_Control read is several seconds of OneLake round-trips even for a
# 3-row table, and the dashboard, monitoring, reports and status pollers
# all re-read the same tables within seconds of each other. Successful
# reads are cached briefly; every write/clear/init/drop through this class
# invalidates the affected entries immediately. The short TTL bounds how
# stale data written *outside* this app (e.g. by a running Fabric notebook)
# can appear.
_READ_CACHE_TTL = 5.0
_read_cache: dict[tuple, tuple[dict, float]] = {}
_read_cache_lock = threading.Lock()


def _invalidate(client_id: str, table: Optional[str] = None) -> None:
    with _read_cache_lock:
        for key in [k for k in _read_cache if k[0] == client_id and (table is None or k[1] == table)]:
            _read_cache.pop(key, None)


CONTROL_LAYER = "control"

# Table names inside LH_Control  (snake_case — matches metadata_* tables convention)
TABLE_JOBS = "table_jobs"
WATERMARKS = "watermarks"
JOB_SCHEDULES = "job_schedules"
MOVEMENT_RUN_HISTORY = "movement_run_history"
SCHEDULE_HISTORY = "schedule_history"
VALIDATION_PLANS = "validation_plans"
VALIDATION_HISTORY = "validation_history"

# Run-ID metadata tracking tables
METADATA_JOB_RUN = "job_run"
METADATA_JOB_RUN_TABLE = "job_run_table"
METADATA_VALIDATION_RESULT = "validation_result"

ALL_TABLES = [
    TABLE_JOBS, WATERMARKS, JOB_SCHEDULES, MOVEMENT_RUN_HISTORY,
    SCHEDULE_HISTORY, VALIDATION_PLANS, VALIDATION_HISTORY,
    METADATA_JOB_RUN, METADATA_JOB_RUN_TABLE, METADATA_VALIDATION_RESULT,
]

# One representative row per table, used only to seed the Delta schema when
# a table is created eagerly via ``init_tables()`` (the row itself is
# deleted immediately after creation — tables start empty).
_TABLE_SCHEMAS = {
    TABLE_JOBS: {
        "job_id": "", "source_schema": "", "source_table": "", "load_type": "full",
        "incremental_column": "", "primary_key": "", "pii_columns": [],
        "layer": "bronze", "enabled": True, "schedule_cron": "", "notes": "",
    },
    WATERMARKS: {"key": "", "value": "", "updated_at": ""},
    JOB_SCHEDULES: {
        "schedule_id": "", "client_id": "", "name": "", "description": "",
        "tables": [], "job_ids": [], "load_type": "full", "incremental_column": "", "primary_key": "",
        "build_silver": True, "frequency": "daily", "max_retries": 2,
        "notification_email": "", "notify_on_failure": True, "notify_on_success": False,
        "status": "active", "created_at": "", "updated_at": "", "last_run_at": "",
        "next_run_at": "", "total_runs": 0, "total_successes": 0, "total_failures": 0,
        "history": [],
    },
    MOVEMENT_RUN_HISTORY: {
        "run_id": "", "run_at": "", "load_type": "full", "build_silver": True,
        "total": 0, "bronze_ok": 0, "silver_ok": 0, "total_rows": 0,
        "duration_sec": 0.0, "throughput_rows_per_sec": 0.0,
        "retried_tables": 0, "failed_tables": 0, "success": True,
        "results": [], "message": "",
    },
    SCHEDULE_HISTORY: {
        "client_id": "", "history_id": "", "schedule_id": "", "triggered_at": "",
        "outcome": "success", "run_id": "", "total_rows": 0, "jobs_total": 0,
        "jobs_succeeded": 0, "jobs_failed": 0, "error_summary": "", "completed_at": "",
    },
    VALIDATION_PLANS: {"plan_id": "", "name": "", "tables": [], "created_at": ""},
    VALIDATION_HISTORY: {
        "run_at": "", "validation_type": "full", "sample_pct": 100, "total": 0,
        "passed": 0, "mismatched": 0, "errors": 0, "success": True,
        "results": [], "message": "",
    },
    # Run-ID metadata tracking
    METADATA_JOB_RUN: {
        "run_id": "", "client_id": "", "status": "RUNNING",
        "load_type": "full", "build_silver": True,
        "total_tables": 0, "success_count": 0, "failed_count": 0,
        "started_at": "", "completed_at": "", "duration_sec": 0.0,
        "message": "",
    },
    METADATA_JOB_RUN_TABLE: {
        "run_id": "", "client_id": "", "source_fqn": "", "target_table": "",
        "layer": "bronze", "status": "PENDING",
        "rows_read": 0, "rows_written": 0, "attempts": 0,
        "started_at": "", "completed_at": "", "duration_sec": 0.0,
        "error_message": "",
    },
    METADATA_VALIDATION_RESULT: {
        "run_id": "", "client_id": "", "validation_run_at": "",
        "table_fqn": "", "target_table": "", "validation_type": "full",
        "source_rows": 0, "target_rows": 0, "row_match": True,
        "source_cols": 0, "target_cols": 0, "schema_match": True,
        "status": "pass", "message": "",
    },
}


def _flatten(row: dict) -> dict:
    """JSON-serialise nested list/dict values so every row is flat scalar
    columns — avoids Arrow/Delta schema-evolution issues across runs whose
    nested shape (e.g. per-table results) varies."""
    out = {}
    for k, v in row.items():
        out[k] = json.dumps(v, default=str) if isinstance(v, (list, dict)) else v
    return out


def _unflatten(row: dict, json_cols: set) -> dict:
    out = dict(row)
    for k in json_cols:
        v = out.get(k)
        if isinstance(v, str) and v:
            try:
                out[k] = json.loads(v)
            except Exception:  # noqa: BLE001
                pass
    return out


class ControlStore:
    """Thin, always-degrading wrapper around the LH_Control lakehouse.

    Every method returns a safe empty/failure value instead of raising, so
    callers can unconditionally try LH_Control first and fall back to their
    local JSON cache without special-casing "not configured yet"."""

    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._conn_cfg = ConnectionConfigService()

    def is_configured(self, client_id: str) -> bool:
        cfg = self._clients.get_client(client_id)
        if not cfg or not cfg.fabric_env:
            return False
        lt = (cfg.fabric_env.layer_targets or {}).get(CONTROL_LAYER)
        return bool(lt and lt.item_name)

    def _resolve_secret(self, client_id: str, conn) -> str:
        """Fetch the Fabric service-principal secret from Azure Key Vault
        (never persisted to disk), honoring a per-client vault/secret-name
        override. Falls back to any already-stored secret on ``conn`` if
        Key Vault can't be reached, so existing setups keep working."""
        try:
            kv = self._conn_cfg.get(client_id).keyvault
            return keyvault_service.get_destination_secret(
                "fabric",
                vault_name=kv.vault_name if kv else None,
                vault_url=kv.vault_url if kv else None,
                secret_name_override=keyvault_service.destination_secret_override(kv, "fabric"),
            )
        except keyvault_service.KeyVaultError:
            if conn.aad_client_secret:
                return conn.aad_client_secret
            raise

    def _resolve_target(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg or not cfg.fabric_env:
            raise ValueError("No Fabric destination configured.")
        lt = (cfg.fabric_env.layer_targets or {}).get(CONTROL_LAYER)
        if not lt or not lt.item_name:
            raise ValueError("LH_Control is not configured. Set it on the Connection page.")
        fab = cfg.fabric_env.connection
        try:
            secret = self._resolve_secret(client_id, fab)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc
        fab = fab.model_copy(update={"aad_client_secret": secret})
        it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
        return fabric.resolve_item_target(fab, it, lt.item_name), fab

    def write_rows(self, client_id: str, table: str, rows: list, mode: str = "append",
                   merge_keys: Optional[list] = None) -> dict:
        """Write rows to a LH_Control Delta table. Never raises.

        Special case: mode="overwrite" with an EMPTY rows list means
        "replace the table's contents with nothing" (e.g. deleting the
        very last remaining record) — this must still actually clear the
        table, not silently no-op, otherwise the "deleted" record would
        keep reappearing. append/merge with no rows genuinely has
        nothing to do, so those short-circuit as before.
        """
        _invalidate(client_id, table)
        if not rows:
            if mode != "overwrite":
                return {"success": True, "message": "no rows to write"}
            try:
                target, fab = self._resolve_target(client_id)
                return fabric.clear_delta_table(fab, target, table)
            except Exception as exc:  # noqa: BLE001
                logger.info("LH_Control clear skipped for %s.%s: %s", client_id, table, exc)
                return {"success": False, "message": str(exc)}
        if not fabric.DELTALAKE_AVAILABLE:
            return {"success": False, "message": "deltalake is not installed."}
        try:
            import pyarrow as pa  # noqa: PLC0415
            target, fab = self._resolve_target(client_id)
            pa_table = pa.Table.from_pylist([_flatten(r) for r in rows])
            return fabric.write_delta_to_lakehouse(fab, target, table, pa_table, mode=mode, merge_keys=merge_keys)
        except Exception as exc:  # noqa: BLE001
            logger.info("LH_Control write skipped for %s.%s: %s", client_id, table, exc)
            return {"success": False, "message": str(exc)}

    def read_rows(self, client_id: str, table: str, json_cols: Optional[set] = None) -> list:
        """Read all rows from a LH_Control Delta table. Returns [] on any
        failure (not configured, table not created yet, network error) so
        callers can transparently fall back to their JSON cache.

        For callers that need to distinguish "genuinely empty" from
        "couldn't reach Fabric" (e.g. to decide whether falling back to a
        local cache is actually safe), use :meth:`read_rows_detailed`
        instead — this method collapses both cases to ``[]`` and cannot
        tell them apart."""
        return self.read_rows_detailed(client_id, table, json_cols)["rows"]

    def read_rows_detailed(self, client_id: str, table: str, json_cols: Optional[set] = None) -> dict:
        """Read all rows from a LH_Control Delta table, distinguishing a
        genuine connectivity/auth failure from a legitimate empty result.

        Returns ``{"ok": bool, "rows": [...], "message": str}``:

        * ``ok=True``  — Fabric was reached successfully. ``rows`` may
          still be ``[]`` if the table is genuinely empty (e.g. it was
          just wiped by "Clean All Data", or never written to yet). This
          result should be TRUSTED as-is — callers must not fall back to
          a stale local cache in this case.
        * ``ok=False`` — Fabric could not be reached at all (not
          configured, auth failure, workspace/item not found, network
          error). Only in this case is it reasonable for a caller to fall
          back to a local cache, since the true state of Fabric is
          unknown.
        """
        key = (client_id, table, frozenset(json_cols or ()))
        now = time.monotonic()
        with _read_cache_lock:
            hit = _read_cache.get(key)
        if hit and hit[1] > now:
            return copy.deepcopy(hit[0])
        result = self._read_rows_uncached(client_id, table, json_cols)
        if result.get("ok"):
            with _read_cache_lock:
                _read_cache[key] = (copy.deepcopy(result), now + _READ_CACHE_TTL)
        return result

    def _read_rows_uncached(self, client_id: str, table: str, json_cols: Optional[set] = None) -> dict:
        if not fabric.DELTALAKE_AVAILABLE:
            return {"ok": False, "rows": [], "message": "deltalake is not installed."}
        try:
            target, fab = self._resolve_target(client_id)
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "rows": [], "message": str(exc)}
        try:
            rd = fabric.read_delta_table(fab, target, table)
        except Exception as exc:  # noqa: BLE001
            logger.info("LH_Control read failed for %s.%s: %s", client_id, table, exc)
            return {"ok": False, "rows": [], "message": str(exc)}
        if not rd.get("success"):
            msg = rd.get("message", "") or ""
            # "not found" means the Delta table simply doesn't exist yet —
            # never written to, or removed by a deliberate clean. That IS
            # a legitimate empty result, not a connectivity failure.
            if "not found" in msg.lower():
                return {"ok": True, "rows": [], "message": msg}
            logger.info("LH_Control read failed for %s.%s: %s", client_id, table, msg)
            return {"ok": False, "rows": [], "message": msg}
        try:
            recs = rd["df"].to_dict("records")
            jc = json_cols or set()
            return {"ok": True, "rows": [_unflatten(r, jc) for r in recs], "message": ""}
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "rows": [], "message": str(exc)}

    # ── eager provisioning (Settings page "Initialize Control Tables") ──
    def init_tables(self, client_id: str) -> dict:
        """Create all LH_Control metadata tables now (idempotent — existing
        tables are left untouched), instead of waiting for each one's first
        real write. Never raises."""
        _invalidate(client_id)
        if not fabric.DELTALAKE_AVAILABLE:
            return {"success": False, "message": "deltalake is not installed on the server.", "tables": {}}
        try:
            target, fab = self._resolve_target(client_id)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": str(exc), "tables": {}}
        results = {}
        for name, sample in _TABLE_SCHEMAS.items():
            results[name] = fabric.create_delta_table_if_missing(fab, target, name, _flatten(sample))
        ok = all(r.get("success") for r in results.values())
        return {"success": ok, "tables": results}

    def drop_tables(self, client_id: str, table_names: list) -> dict:
        """Delete specific Delta tables from LH_Control by name. Never raises."""
        _invalidate(client_id)
        if not fabric.DELTALAKE_AVAILABLE:
            return {"success": False, "message": "deltalake is not installed.", "tables": {}}
        try:
            target, fab = self._resolve_target(client_id)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": str(exc), "tables": {}}
        results = {}
        for name in table_names:
            results[name] = fabric.delete_delta_table(fab, target, name)
        ok = all(r.get("success") for r in results.values())
        return {"success": ok, "tables": results}

    def status(self, client_id: str) -> dict:
        """Report which LH_Control tables exist yet.

        Uses a single OneLake directory listing instead of one
        ``is_deltatable`` round-trip per table (previously ~10 sequential
        network calls) — this is what made "Check Status" slow."""
        if not fabric.DELTALAKE_AVAILABLE:
            return {"configured": False, "tables": {t: False for t in ALL_TABLES}}
        try:
            target, fab = self._resolve_target(client_id)
        except Exception:  # noqa: BLE001
            return {"configured": False, "tables": {t: False for t in ALL_TABLES}}
        listed = fabric.list_lakehouse_tables(fab, target)
        existing = set(listed.get("tables") or [])
        return {"configured": True, "tables": {t: (t in existing) for t in ALL_TABLES}}

    # ── "already migrated" lookup (Job Configuration auto-discover) ──
    def configured_tables(self, client_id: str) -> list[dict]:
        """Which source tables already have at least one recorded Bronze
        load, aggregated from LH_Control.MOVEMENT_RUN_HISTORY.

        Fabric-only: never touches the source system (Snowflake/Synapse).
        Replaces the previous approach of querying a
        ``METACONFIGDB.MIGRATION_METADATA`` table on the source, which
        needlessly opened a source-system connection just to answer a
        UI "is this table configured?" question."""
        runs = self.read_rows(client_id, MOVEMENT_RUN_HISTORY, json_cols={"results"})
        agg: dict[tuple, dict] = {}
        for run in runs:
            run_at = run.get("run_at") or ""
            for r in (run.get("results") or []):
                src = (r.get("source") or "").strip()
                parts = src.split(".")
                if len(parts) < 2:
                    continue
                schema, table = parts[-2], parts[-1]
                key = (schema, table)
                entry = agg.setdefault(key, {
                    "source_schema": schema, "source_table": table,
                    "last_status": "", "last_migrated": "",
                    "total_rows": 0, "run_count": 0,
                })
                entry["run_count"] += 1
                entry["total_rows"] += int(r.get("rows") or 0)
                if run_at >= entry["last_migrated"]:
                    entry["last_migrated"] = run_at
                    entry["last_status"] = r.get("status") or ""
        return sorted(agg.values(), key=lambda e: (e["source_schema"], e["source_table"]))
