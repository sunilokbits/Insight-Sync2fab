"""Snowflake → Fabric Job Scheduler service.

Mirrors the mechanics of ``scheduler_service.py`` (in-memory schedules +
``threading.Timer`` for recurring execution, run history) but is Fabric-
native: it persists to a lightweight per-client JSON store (matching the
cost-aware JSON-store pattern already used for run/watermark history)
instead of Snowflake metadata tables, and triggers
``FabricMigrationService.run_data_movement`` — the Data Movement executor —
instead of the Snowflake-only ``DataMigrationService``.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from app.services.client_service import ClientService
from app.services.fabric_migration_service import FabricMigrationService
from app.services.control_store import (
    ControlStore, JOB_SCHEDULES as _JOB_SCHEDULES, SCHEDULE_HISTORY as _SCHEDULE_HISTORY,
    TABLE_JOBS as _TABLE_JOBS,
)

logger = logging.getLogger(__name__)

_STORE_DIR = Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))

_FREQ_SECONDS = {
    "once": 0,
    "every_5_min": 300,
    "every_15_min": 900,
    "every_30_min": 1800,
    "hourly": 3600,
    "every_6_hours": 21600,
    "every_12_hours": 43200,
    "daily": 86400,
    "weekly": 604800,
}

# In-process state (per-server; mirrors scheduler_service.py's approach)
_schedules: dict[str, dict] = {}          # schedule_id -> schedule dict
_timers: dict[str, threading.Timer] = {}  # schedule_id -> Timer
_loaded_clients: set[str] = set()
_lock = threading.Lock()


class FabricSchedulerService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._movement = FabricMigrationService(self._clients)
        self._control = ControlStore(self._clients)

    # ── persistence ──────────────────────────────────────
    # LH_Control.JOB_SCHEDULES is the primary source of truth (merge/upsert
    # on schedule_id); the JSON file + in-memory cache are a startup/cache
    # fallback for when LH_Control is unreachable or not yet configured.
    def _store_path(self, client_id: str) -> Path:
        return _STORE_DIR / f"fabric_schedules_{client_id}.json"

    def _load_from_disk(self, client_id: str) -> None:
        if client_id in _loaded_clients:
            return
        data = self._control.read_rows(client_id, _JOB_SCHEDULES, json_cols={"tables", "job_ids", "history"})
        if not data:
            fp = self._store_path(client_id)
            if fp.exists():
                try:
                    data = json.loads(fp.read_text(encoding="utf-8"))
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Could not load Fabric schedules for %s: %s", client_id, exc)
                    data = []
        for sched in data:
            sched.setdefault("history", [])
            _schedules[sched["schedule_id"]] = sched
        _loaded_clients.add(client_id)
        # Re-arm timers for active schedules after a server restart
        for sched in list(_schedules.values()):
            if sched.get("client_id") == client_id and sched.get("status") == "active":
                self._arm_timer(sched["schedule_id"])

    def _persist(self, client_id: str) -> None:
        items = [s for s in _schedules.values() if s.get("client_id") == client_id]
        try:
            self._store_path(client_id).write_text(json.dumps(items, indent=2, default=str), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not persist Fabric schedules for %s: %s", client_id, exc)
        self._control.write_rows(client_id, _JOB_SCHEDULES, items, mode="merge", merge_keys=["schedule_id"])

    # ── CRUD ─────────────────────────────────────────────
    def list_schedules(self, client_id: str) -> list[dict]:
        self._load_from_disk(client_id)
        return [s for s in _schedules.values() if s.get("client_id") == client_id]

    def get_schedule(self, client_id: str, schedule_id: str) -> Optional[dict]:
        self._load_from_disk(client_id)
        s = _schedules.get(schedule_id)
        return s if s and s.get("client_id") == client_id else None

    def create_schedule(self, client_id: str, payload: dict) -> dict:
        self._load_from_disk(client_id)
        now = datetime.now(timezone.utc)
        schedule_id = uuid.uuid4().hex[:12]
        sched = {
            "schedule_id": schedule_id, "client_id": client_id,
            "name": payload.get("name", f"schedule-{schedule_id}"),
            "description": payload.get("description", ""),
            "tables": payload.get("tables", []),  # [] = use Job Configuration's saved table_jobs
            "job_ids": payload.get("job_ids", []),  # [] = ALL enabled jobs; otherwise this specific subset
            "load_type": payload.get("load_type", "full"),
            "incremental_column": payload.get("incremental_column") or None,
            "primary_key": payload.get("primary_key") or None,
            "build_silver": bool(payload.get("build_silver", True)),
            "frequency": payload.get("frequency", "daily"),
            "max_retries": int(payload.get("max_retries", 2)),
            "notification_email": payload.get("notification_email", ""),
            "notify_on_failure": bool(payload.get("notify_on_failure", True)),
            "notify_on_success": bool(payload.get("notify_on_success", False)),
            "status": "active",
            "created_at": now.isoformat(), "updated_at": now.isoformat(),
            "last_run_at": None, "next_run_at": None,
            "total_runs": 0, "total_successes": 0, "total_failures": 0,
            "history": [],
        }
        _schedules[schedule_id] = sched
        self._persist(client_id)
        self._arm_timer(schedule_id)
        return sched

    def update_schedule(self, client_id: str, schedule_id: str, payload: dict) -> Optional[dict]:
        sched = self.get_schedule(client_id, schedule_id)
        if not sched:
            return None
        for k, v in payload.items():
            if v is not None and k in sched:
                sched[k] = v
        sched["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._persist(client_id)
        if sched["status"] == "active":
            self._arm_timer(schedule_id)
        return sched

    def delete_schedule(self, client_id: str, schedule_id: str) -> bool:
        sched = self.get_schedule(client_id, schedule_id)
        if not sched:
            return False
        self._cancel_timer(schedule_id)
        _schedules.pop(schedule_id, None)
        self._persist(client_id)
        return True

    def pause_schedule(self, client_id: str, schedule_id: str) -> Optional[dict]:
        sched = self.get_schedule(client_id, schedule_id)
        if not sched:
            return None
        sched["status"] = "paused"
        self._cancel_timer(schedule_id)
        self._persist(client_id)
        return sched

    def resume_schedule(self, client_id: str, schedule_id: str) -> Optional[dict]:
        sched = self.get_schedule(client_id, schedule_id)
        if not sched:
            return None
        sched["status"] = "active"
        self._persist(client_id)
        self._arm_timer(schedule_id)
        return sched

    # ── execution ────────────────────────────────────────
    def trigger_now(self, client_id: str, schedule_id: str) -> Optional[dict]:
        sched = self.get_schedule(client_id, schedule_id)
        if not sched:
            return None
        return self._execute(sched)

    def get_schedule_history(
        self, client_id: str, schedule_id: str,
        from_date: Optional[str] = None, to_date: Optional[str] = None,
        limit: int = 20,
    ) -> Optional[list[dict]]:
        """Return this schedule's run history from LH_Control.SCHEDULE_HISTORY
        (the durable metadata table every run is appended to in ``_execute``),
        newest first, optionally narrowed to a ``[from_date, to_date]`` range
        (``YYYY-MM-DD``, inclusive) and always capped at ``limit`` records
        (default the latest 20). Falls back to the in-memory/JSON-cached
        ``sched["history"]`` only if LH_Control can't be reached at all —
        the same degrade-gracefully pattern used everywhere else in this
        service, since the metadata table IS the source of truth once
        LH_Control is configured.
        """
        sched = self.get_schedule(client_id, schedule_id)
        if not sched:
            return None
        detailed = self._control.read_rows_detailed(client_id, _SCHEDULE_HISTORY)
        if detailed.get("ok"):
            rows = [r for r in detailed["rows"] if r.get("schedule_id") == schedule_id]
        else:
            rows = list(sched.get("history", []))
        rows.sort(key=lambda r: r.get("triggered_at") or "", reverse=True)
        if from_date:
            rows = [r for r in rows if (r.get("triggered_at") or "") >= from_date]
        if to_date:
            # Inclusive of the whole end day when only a date (no time) is given.
            upper = to_date if len(to_date) > 10 else to_date + "T23:59:59"
            rows = [r for r in rows if (r.get("triggered_at") or "") <= upper]
        if limit:
            rows = rows[:limit]
        return rows

    def _resolve_tables(self, sched: dict) -> list[dict]:
        if sched.get("tables"):
            return sched["tables"]
        # Fall back to Job Configuration's per-table jobs — read live from
        # LH_Control.TABLE_JOBS (sole source of truth, no local JSON cache).
        client_id = sched["client_id"]
        jobs = self._control.read_rows(client_id, _TABLE_JOBS, json_cols={"pii_columns"})
        # Need database context — best-effort: use the configured Snowflake source's database
        from app.models.source_model import SourceType
        cfg = self._clients.get_client(client_id)
        db = None
        if cfg:
            src = next(
                (s for s in cfg.sources
                 if s.connection.source_type in (
                     SourceType.SNOWFLAKE, SourceType.AZURE_SYNAPSE, SourceType.SQL_SERVER, SourceType.AZURE_SQL,
                 )),
                None,
            )
            db = src.connection.database if src else None
        # If the schedule was created against a specific subset of saved jobs
        # (job_ids picked on the Job Scheduler page), only run those —
        # regardless of their current "enabled" flag, since the user
        # explicitly chose them for this schedule. Otherwise fall back to
        # whatever is currently enabled in Job Configuration.
        job_ids = set(sched.get("job_ids") or [])
        if job_ids:
            jobs = [j for j in jobs if j.get("job_id") in job_ids]
        else:
            jobs = [j for j in jobs if j.get("enabled", True)]
        # Carry each table's OWN load_type/incremental_column/primary_key
        # (set per-row on the Job Configuration page) through to the run —
        # run_data_movement() already prefers these per-table values over
        # the schedule-level ones (see "Per-table overrides" in its loop),
        # but only if we actually pass them here. Without this, every table
        # in a multi-table schedule would be forced onto the ONE
        # Incremental Column / Primary Key entered on the schedule form,
        # even though different tables typically need different columns.
        return [
            {
                "database": db, "schema": j["source_schema"], "table": j["source_table"],
                "load_type": j.get("load_type") or None,
                "incremental_column": j.get("incremental_column") or None,
                "primary_key": j.get("primary_key") or None,
            }
            for j in jobs if db
        ]

    def _execute(self, sched: dict) -> dict:
        client_id = sched["client_id"]
        tables = self._resolve_tables(sched)
        history_entry = {
            "history_id": uuid.uuid4().hex[:12], "schedule_id": sched["schedule_id"],
            "triggered_at": datetime.now(timezone.utc).isoformat(),
            "outcome": "running", "run_id": None, "total_rows": 0,
            "jobs_total": len(tables), "jobs_succeeded": 0, "jobs_failed": 0,
            "error_summary": "",
        }
        if not tables:
            history_entry["outcome"] = "failed"
            history_entry["error_summary"] = "No tables resolved (configure Job Configuration or attach tables to the schedule)."
        else:
            try:
                result = self._movement.run_data_movement(
                    client_id, tables,
                    load_type=sched.get("load_type", "full"),
                    incremental_column=sched.get("incremental_column"),
                    primary_key=sched.get("primary_key"),
                    build_silver=sched.get("build_silver", True),
                    max_retries=sched.get("max_retries", 2),
                )
                history_entry["run_id"] = result.get("run_id")
                history_entry["total_rows"] = result.get("total_rows", 0)
                history_entry["jobs_succeeded"] = result.get("bronze_ok", 0)
                history_entry["jobs_failed"] = len(tables) - result.get("bronze_ok", 0)
                history_entry["outcome"] = "success" if result.get("success") else "partial"
                if not result.get("success"):
                    history_entry["error_summary"] = result.get("message", "")
            except Exception as exc:  # noqa: BLE001
                history_entry["outcome"] = "failed"
                history_entry["error_summary"] = str(exc)
                logger.warning("Scheduled Fabric run failed for schedule %s: %s", sched["schedule_id"], exc)

        history_entry["completed_at"] = datetime.now(timezone.utc).isoformat()
        sched["history"].insert(0, history_entry)
        sched["history"] = sched["history"][:100]
        sched["last_run_at"] = history_entry["triggered_at"]
        sched["total_runs"] += 1
        if history_entry["outcome"] == "success":
            sched["total_successes"] += 1
        elif history_entry["outcome"] in ("failed", "partial"):
            sched["total_failures"] += 1
        self._persist(client_id)
        self._control.write_rows(client_id, _SCHEDULE_HISTORY,
                                  [{"client_id": client_id, **history_entry}], mode="append")
        return history_entry

    # ── timer mechanism ──────────────────────────────────
    def _cancel_timer(self, schedule_id: str) -> None:
        t = _timers.pop(schedule_id, None)
        if t:
            t.cancel()

    def _arm_timer(self, schedule_id: str) -> None:
        with _lock:
            self._cancel_timer(schedule_id)
            sched = _schedules.get(schedule_id)
            if not sched or sched.get("status") != "active":
                return
            interval = _FREQ_SECONDS.get(sched.get("frequency"), 86400)
            if interval <= 0:  # "once" — do not re-arm after firing
                if sched.get("total_runs", 0) > 0:
                    return
                interval = 5  # fire almost immediately for a one-off schedule
            timer = threading.Timer(interval, self._timer_callback, args=[schedule_id])
            timer.daemon = True
            _timers[schedule_id] = timer
            sched["next_run_at"] = (datetime.now(timezone.utc) + timedelta(seconds=interval)).isoformat()
            timer.start()

    def _timer_callback(self, schedule_id: str) -> None:
        sched = _schedules.get(schedule_id)
        if not sched:
            return
        try:
            self._execute(sched)
        finally:
            if sched.get("frequency") == "once":
                sched["status"] = "expired"
                self._persist(sched["client_id"])
            elif sched.get("status") == "active":
                self._arm_timer(schedule_id)
