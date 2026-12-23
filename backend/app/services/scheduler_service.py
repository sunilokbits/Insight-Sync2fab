"""Job Scheduler Service – create / update / trigger / track scheduled
migration jobs.  Persists schedule configurations and run history to
METACONFIGDB.MIGRATION_METADATA in Snowflake for durability. Uses an
in-memory cache + timers for active scheduling."""

from __future__ import annotations

import json
import logging
import threading
import uuid
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict

from app.models.scheduler_model import (
    CreateScheduleRequest,
    UpdateScheduleRequest,
    RunOutcome,
    ScheduleConfig,
    ScheduleFrequency,
    ScheduledRunHistory,
    ScheduleStatus,
)
from app.models.data_migration_model import MigrationRunRequest, RunStatus, JobStatus
from app.services.data_migration_service import DataMigrationService, _runs
from app.services.client_service import ClientService
from app.engine.snowflake_connector import get_snowflake_connection

logger = logging.getLogger(__name__)
_client_svc = ClientService()
_dm_svc = DataMigrationService()

# In-memory cache (keyed by schedule_id) – loaded from Snowflake on first access
_schedules: Dict[str, ScheduleConfig] = {}
_cache_loaded: Dict[str, bool] = {}  # keyed by client_id

# Cooldown so a failing/unreachable Snowflake account (e.g. locked, network
# error) isn't retried on EVERY request that touches the scheduler (dashboard
# summary, schedule list, etc.) — without this, each such request pays the
# full connect-then-fail latency and logs a fresh traceback.
_load_failed_at: Dict[str, datetime] = {}  # keyed by client_id
_LOAD_RETRY_COOLDOWN = timedelta(minutes=5)

# Timer handles (keyed by schedule_id)
_timers: Dict[str, threading.Timer] = {}

META_DB = "METACONFIGDB"
META_SCHEMA = "MIGRATION_METADATA"
HISTORY_TABLE = "SCHEDULE_HISTORY"
SCHEDULES_TABLE = "JOB_SCHEDULES"

# ── Frequency → seconds mapping ──────────────────────────
_FREQ_SECONDS = {
    ScheduleFrequency.EVERY_5_MIN: 300,
    ScheduleFrequency.EVERY_15_MIN: 900,
    ScheduleFrequency.EVERY_30_MIN: 1800,
    ScheduleFrequency.HOURLY: 3600,
    ScheduleFrequency.EVERY_6_HOURS: 21600,
    ScheduleFrequency.EVERY_12_HOURS: 43200,
    ScheduleFrequency.DAILY: 86400,
    ScheduleFrequency.WEEKLY: 604800,
    ScheduleFrequency.MONTHLY: 2592000,
}


def _sf(client_id: str):
    """Return Snowflake config for client, or None."""
    c = _client_svc.get_client(client_id)
    return c.snowflake_env if c else None


class SchedulerService:
    """Manages scheduled migration jobs – persisted in Snowflake."""

    # ══════════════════════════════════════════════════════════
    #  DDL – Ensure both tables exist
    # ══════════════════════════════════════════════════════════
    def _ensure_tables(self, sf_config) -> None:
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {META_DB}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {META_DB}.{META_SCHEMA}")

            # ── JOB_SCHEDULES table
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {META_DB}.{META_SCHEMA}.{SCHEDULES_TABLE} (
                    ID                  NUMBER AUTOINCREMENT PRIMARY KEY,
                    SCHEDULE_ID         VARCHAR(64)   NOT NULL UNIQUE,
                    NAME                VARCHAR(512)  NOT NULL,
                    DESCRIPTION         VARCHAR(2000),
                    JOB_IDS             VARCHAR(8000),
                    SOURCE_SCHEMA_FILTER VARCHAR(512),
                    SOURCE_TABLE_FILTER VARCHAR(512),
                    FREQUENCY           VARCHAR(64)   NOT NULL,
                    CRON_EXPRESSION     VARCHAR(256),
                    START_DATE          VARCHAR(64),
                    END_DATE            VARCHAR(64),
                    PREFERRED_TIME      VARCHAR(16)   DEFAULT '02:00',
                    STATUS              VARCHAR(32)   NOT NULL DEFAULT 'active',
                    MAX_RETRIES         NUMBER(5,0)   DEFAULT 0,
                    RETRY_DELAY_MINUTES NUMBER(5,0)   DEFAULT 5,
                    NOTIFY_ON_FAILURE   BOOLEAN       DEFAULT TRUE,
                    NOTIFY_ON_SUCCESS   BOOLEAN       DEFAULT FALSE,
                    NOTIFICATION_EMAIL  VARCHAR(512),
                    TOTAL_RUNS          NUMBER(10,0)  DEFAULT 0,
                    TOTAL_SUCCESSES     NUMBER(10,0)  DEFAULT 0,
                    TOTAL_FAILURES      NUMBER(10,0)  DEFAULT 0,
                    LAST_RUN_AT         TIMESTAMP_NTZ,
                    NEXT_RUN_AT         TIMESTAMP_NTZ,
                    CREATED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    UPDATED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)

            # ── SCHEDULE_HISTORY table
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {META_DB}.{META_SCHEMA}.{HISTORY_TABLE} (
                    ID                NUMBER AUTOINCREMENT PRIMARY KEY,
                    HISTORY_ID        VARCHAR(64)  NOT NULL,
                    SCHEDULE_ID       VARCHAR(64)  NOT NULL,
                    SCHEDULE_NAME     VARCHAR(512),
                    RUN_ID            VARCHAR(64),
                    OUTCOME           VARCHAR(32)  NOT NULL,
                    TRIGGERED_AT      TIMESTAMP_NTZ,
                    STARTED_AT        TIMESTAMP_NTZ,
                    COMPLETED_AT      TIMESTAMP_NTZ,
                    ELAPSED_SECONDS   FLOAT,
                    TOTAL_ROWS        NUMBER(38,0),
                    MIGRATED_ROWS     NUMBER(38,0),
                    JOBS_TOTAL        NUMBER(10,0),
                    JOBS_SUCCEEDED    NUMBER(10,0),
                    JOBS_FAILED       NUMBER(10,0),
                    ERROR_SUMMARY     VARCHAR(4000),
                    CREATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            cur.close()
            logger.info("Scheduler tables ensured (JOB_SCHEDULES + SCHEDULE_HISTORY).")
        except Exception:
            logger.warning("Could not ensure scheduler tables", exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    # ══════════════════════════════════════════════════════════
    #  Snowflake ↔ Cache helpers
    # ══════════════════════════════════════════════════════════
    def _load_cache(self, client_id: str) -> None:
        """Load all schedules from Snowflake into in-memory cache (once per client).

        On failure (e.g. the Snowflake account is locked/unreachable), retries
        are throttled to once per ``_LOAD_RETRY_COOLDOWN`` instead of on every
        single request, so a persistently-failing account doesn't add a full
        connect-then-fail delay (and a fresh traceback) to every dashboard/
        scheduler API call."""
        if _cache_loaded.get(client_id):
            return
        failed_at = _load_failed_at.get(client_id)
        if failed_at and datetime.now(timezone.utc) - failed_at < _LOAD_RETRY_COOLDOWN:
            return
        sf = _sf(client_id)
        if not sf:
            return
        self._ensure_tables(sf)
        conn = None
        try:
            conn = get_snowflake_connection(sf)
            cur = conn.cursor()
            cur.execute(f"""
                SELECT SCHEDULE_ID, NAME, DESCRIPTION, JOB_IDS,
                       SOURCE_SCHEMA_FILTER, SOURCE_TABLE_FILTER,
                       FREQUENCY, CRON_EXPRESSION, START_DATE, END_DATE,
                       PREFERRED_TIME, STATUS, MAX_RETRIES, RETRY_DELAY_MINUTES,
                       NOTIFY_ON_FAILURE, NOTIFY_ON_SUCCESS, NOTIFICATION_EMAIL,
                       TOTAL_RUNS, TOTAL_SUCCESSES, TOTAL_FAILURES,
                       LAST_RUN_AT, NEXT_RUN_AT, CREATED_AT, UPDATED_AT
                FROM {META_DB}.{META_SCHEMA}.{SCHEDULES_TABLE}
                ORDER BY CREATED_AT DESC
            """)
            for r in cur.fetchall():
                sid = r[0]
                job_ids = []
                if r[3]:
                    try:
                        job_ids = json.loads(r[3])
                    except Exception:
                        job_ids = [x.strip() for x in r[3].split(",") if x.strip()]
                sched = ScheduleConfig(
                    schedule_id=sid,
                    name=r[1] or "",
                    description=r[2] or "",
                    job_ids=job_ids,
                    source_schema_filter=r[4],
                    source_table_filter=r[5],
                    frequency=ScheduleFrequency(r[6]) if r[6] else ScheduleFrequency.DAILY,
                    cron_expression=r[7],
                    start_date=r[8],
                    end_date=r[9],
                    preferred_time=r[10] or "02:00",
                    status=ScheduleStatus(r[11]) if r[11] else ScheduleStatus.ACTIVE,
                    max_retries=r[12] or 0,
                    retry_delay_minutes=r[13] or 5,
                    notify_on_failure=r[14] if r[14] is not None else True,
                    notify_on_success=r[15] if r[15] is not None else False,
                    notification_email=r[16],
                    total_runs=r[17] or 0,
                    total_successes=r[18] or 0,
                    total_failures=r[19] or 0,
                    last_run_at=r[20],
                    next_run_at=r[21],
                    created_at=r[22],
                    updated_at=r[23],
                )
                _schedules[sid] = sched
                # Arm timers for active schedules
                if sched.status == ScheduleStatus.ACTIVE:
                    self._arm_timer(client_id, sched)
            cur.close()
            _cache_loaded[client_id] = True
            _load_failed_at.pop(client_id, None)
            logger.info("Loaded %d schedule(s) from Snowflake into cache.", len(_schedules))
        except Exception:
            _load_failed_at[client_id] = datetime.now(timezone.utc)
            logger.warning(
                "Could not load schedules from Snowflake — will not retry for %s",
                _LOAD_RETRY_COOLDOWN, exc_info=True,
            )
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    def _persist_schedule(self, sf_config, sched: ScheduleConfig) -> None:
        """INSERT a new schedule row into Snowflake."""
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()
            cur.execute(f"""
                INSERT INTO {META_DB}.{META_SCHEMA}.{SCHEDULES_TABLE}
                    (SCHEDULE_ID, NAME, DESCRIPTION, JOB_IDS,
                     SOURCE_SCHEMA_FILTER, SOURCE_TABLE_FILTER,
                     FREQUENCY, CRON_EXPRESSION, START_DATE, END_DATE,
                     PREFERRED_TIME, STATUS, MAX_RETRIES, RETRY_DELAY_MINUTES,
                     NOTIFY_ON_FAILURE, NOTIFY_ON_SUCCESS, NOTIFICATION_EMAIL,
                     TOTAL_RUNS, TOTAL_SUCCESSES, TOTAL_FAILURES,
                     LAST_RUN_AT, NEXT_RUN_AT, CREATED_AT, UPDATED_AT)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                sched.schedule_id,
                sched.name,
                sched.description or "",
                json.dumps(sched.job_ids) if sched.job_ids else "[]",
                sched.source_schema_filter,
                sched.source_table_filter,
                sched.frequency.value,
                sched.cron_expression,
                sched.start_date,
                sched.end_date,
                sched.preferred_time,
                sched.status.value,
                sched.max_retries,
                sched.retry_delay_minutes,
                sched.notify_on_failure,
                sched.notify_on_success,
                sched.notification_email,
                sched.total_runs,
                sched.total_successes,
                sched.total_failures,
                sched.last_run_at.isoformat() if sched.last_run_at else None,
                sched.next_run_at.isoformat() if sched.next_run_at else None,
                sched.created_at.isoformat() if sched.created_at else None,
                sched.updated_at.isoformat() if sched.updated_at else None,
            ))
            cur.close()
        except Exception:
            logger.warning("Failed to persist schedule %s", sched.schedule_id, exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    def _update_schedule_in_db(self, sf_config, sched: ScheduleConfig) -> None:
        """UPDATE an existing schedule row in Snowflake."""
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()
            cur.execute(f"""
                UPDATE {META_DB}.{META_SCHEMA}.{SCHEDULES_TABLE}
                SET NAME = %s, DESCRIPTION = %s, JOB_IDS = %s,
                    SOURCE_SCHEMA_FILTER = %s, SOURCE_TABLE_FILTER = %s,
                    FREQUENCY = %s, CRON_EXPRESSION = %s,
                    START_DATE = %s, END_DATE = %s, PREFERRED_TIME = %s,
                    STATUS = %s, MAX_RETRIES = %s, RETRY_DELAY_MINUTES = %s,
                    NOTIFY_ON_FAILURE = %s, NOTIFY_ON_SUCCESS = %s,
                    NOTIFICATION_EMAIL = %s,
                    TOTAL_RUNS = %s, TOTAL_SUCCESSES = %s, TOTAL_FAILURES = %s,
                    LAST_RUN_AT = %s, NEXT_RUN_AT = %s, UPDATED_AT = %s
                WHERE SCHEDULE_ID = %s
            """, (
                sched.name,
                sched.description or "",
                json.dumps(sched.job_ids) if sched.job_ids else "[]",
                sched.source_schema_filter,
                sched.source_table_filter,
                sched.frequency.value,
                sched.cron_expression,
                sched.start_date,
                sched.end_date,
                sched.preferred_time,
                sched.status.value,
                sched.max_retries,
                sched.retry_delay_minutes,
                sched.notify_on_failure,
                sched.notify_on_success,
                sched.notification_email,
                sched.total_runs,
                sched.total_successes,
                sched.total_failures,
                sched.last_run_at.isoformat() if sched.last_run_at else None,
                sched.next_run_at.isoformat() if sched.next_run_at else None,
                sched.updated_at.isoformat() if sched.updated_at else None,
                sched.schedule_id,
            ))
            cur.close()
        except Exception:
            logger.warning("Failed to update schedule %s in DB", sched.schedule_id, exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    def _delete_schedule_from_db(self, sf_config, schedule_id: str) -> None:
        """DELETE a schedule row from Snowflake."""
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()
            cur.execute(
                f"DELETE FROM {META_DB}.{META_SCHEMA}.{SCHEDULES_TABLE} WHERE SCHEDULE_ID = %s",
                (schedule_id,),
            )
            cur.close()
        except Exception:
            logger.warning("Failed to delete schedule %s from DB", schedule_id, exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    # ══════════════════════════════════════════════════════════
    #  History persistence (same as before)
    # ══════════════════════════════════════════════════════════
    def _persist_history(self, sf_config, sched: ScheduleConfig, h: ScheduledRunHistory) -> None:
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()
            cur.execute(f"""
                INSERT INTO {META_DB}.{META_SCHEMA}.{HISTORY_TABLE}
                    (HISTORY_ID, SCHEDULE_ID, SCHEDULE_NAME, RUN_ID, OUTCOME,
                     TRIGGERED_AT, STARTED_AT, COMPLETED_AT, ELAPSED_SECONDS,
                     TOTAL_ROWS, MIGRATED_ROWS, JOBS_TOTAL, JOBS_SUCCEEDED,
                     JOBS_FAILED, ERROR_SUMMARY)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                h.history_id,
                sched.schedule_id,
                sched.name,
                h.run_id or "",
                h.outcome.value,
                h.triggered_at.isoformat() if h.triggered_at else None,
                h.started_at.isoformat() if h.started_at else None,
                h.completed_at.isoformat() if h.completed_at else None,
                h.elapsed_seconds,
                h.total_rows,
                h.migrated_rows,
                h.jobs_total,
                h.jobs_succeeded,
                h.jobs_failed,
                (h.error_summary or "")[:4000],
            ))
            cur.close()
        except Exception:
            logger.warning("Failed to persist schedule history %s", h.history_id, exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    # ── Load history from Snowflake (with optional date filters) ──
    def load_history_from_snowflake(
        self, client_id: str,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
    ) -> List[ScheduledRunHistory]:
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return []
        rows: List[ScheduledRunHistory] = []
        conn = None
        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            sql = f"""
                SELECT HISTORY_ID, SCHEDULE_ID, SCHEDULE_NAME, RUN_ID, OUTCOME,
                       TRIGGERED_AT, STARTED_AT, COMPLETED_AT, ELAPSED_SECONDS,
                       TOTAL_ROWS, MIGRATED_ROWS, JOBS_TOTAL, JOBS_SUCCEEDED,
                       JOBS_FAILED, ERROR_SUMMARY
                FROM {META_DB}.{META_SCHEMA}.{HISTORY_TABLE}
                WHERE 1=1
            """
            params: list = []
            if from_date:
                sql += " AND TRIGGERED_AT >= %s"
                params.append(from_date)
            if to_date:
                sql += " AND TRIGGERED_AT <= %s"
                params.append(to_date + " 23:59:59")
            sql += " ORDER BY TRIGGERED_AT DESC LIMIT 500"
            cur.execute(sql, params)
            for r in cur.fetchall():
                rows.append(ScheduledRunHistory(
                    history_id=r[0],
                    schedule_id=r[1],
                    run_id=r[3] or None,
                    outcome=RunOutcome(r[4]) if r[4] else RunOutcome.PENDING,
                    triggered_at=r[5],
                    started_at=r[6],
                    completed_at=r[7],
                    elapsed_seconds=r[8] or 0.0,
                    total_rows=r[9] or 0,
                    migrated_rows=r[10] or 0,
                    jobs_total=r[11] or 0,
                    jobs_succeeded=r[12] or 0,
                    jobs_failed=r[13] or 0,
                    error_summary=r[14],
                ))
            cur.close()
        except Exception:
            logger.warning("Could not load schedule history from Snowflake", exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
        return rows

    # ══════════════════════════════════════════════════════════
    #  CRUD – all backed by Snowflake
    # ══════════════════════════════════════════════════════════
    def list_schedules(
        self, client_id: str,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
    ) -> List[ScheduleConfig]:
        self._load_cache(client_id)
        result = list(_schedules.values())
        if from_date:
            try:
                fd = datetime.fromisoformat(from_date).replace(tzinfo=timezone.utc)
                result = [s for s in result if s.created_at and s.created_at >= fd]
            except ValueError:
                pass
        if to_date:
            try:
                td = datetime.fromisoformat(to_date).replace(tzinfo=timezone.utc) + timedelta(days=1)
                result = [s for s in result if s.created_at and s.created_at < td]
            except ValueError:
                pass
        return result

    def get_schedule(self, client_id: str, schedule_id: str) -> Optional[ScheduleConfig]:
        self._load_cache(client_id)
        return _schedules.get(schedule_id)

    def create_schedule(self, client_id: str, req: CreateScheduleRequest) -> ScheduleConfig:
        self._load_cache(client_id)
        sid = f"sched-{uuid.uuid4().hex[:12]}"
        now = datetime.now(timezone.utc)

        sched = ScheduleConfig(
            schedule_id=sid,
            name=req.name,
            description=req.description,
            job_ids=req.job_ids,
            source_schema_filter=req.source_schema_filter,
            source_table_filter=req.source_table_filter,
            frequency=req.frequency,
            cron_expression=req.cron_expression,
            start_date=req.start_date,
            end_date=req.end_date,
            preferred_time=req.preferred_time,
            max_retries=req.max_retries,
            retry_delay_minutes=req.retry_delay_minutes,
            notify_on_failure=req.notify_on_failure,
            notify_on_success=req.notify_on_success,
            notification_email=req.notification_email,
            status=ScheduleStatus.ACTIVE,
            created_at=now,
            updated_at=now,
            next_run_at=self._compute_next_run(req.frequency, req.preferred_time, req.start_date),
        )
        _schedules[sid] = sched

        # Persist to Snowflake
        sf = _sf(client_id)
        if sf:
            threading.Thread(target=self._persist_schedule, args=(sf, sched), daemon=True).start()

        # Arm timer
        self._arm_timer(client_id, sched)
        return sched

    def update_schedule(self, client_id: str, schedule_id: str, req: UpdateScheduleRequest) -> Optional[ScheduleConfig]:
        self._load_cache(client_id)
        sched = _schedules.get(schedule_id)
        if not sched:
            return None
        for field, val in req.model_dump(exclude_unset=True).items():
            setattr(sched, field, val)
        sched.updated_at = datetime.now(timezone.utc)
        if req.frequency or req.preferred_time or req.start_date:
            sched.next_run_at = self._compute_next_run(
                sched.frequency, sched.preferred_time, sched.start_date
            )

        # Persist to Snowflake
        sf = _sf(client_id)
        if sf:
            threading.Thread(target=self._update_schedule_in_db, args=(sf, sched), daemon=True).start()
        return sched

    def delete_schedule(self, client_id: str, schedule_id: str) -> bool:
        self._load_cache(client_id)
        self._cancel_timer(schedule_id)
        removed = _schedules.pop(schedule_id, None) is not None
        if removed:
            sf = _sf(client_id)
            if sf:
                threading.Thread(target=self._delete_schedule_from_db, args=(sf, schedule_id), daemon=True).start()
        return removed

    def pause_schedule(self, client_id: str, schedule_id: str) -> Optional[ScheduleConfig]:
        self._load_cache(client_id)
        sched = _schedules.get(schedule_id)
        if not sched:
            return None
        sched.status = ScheduleStatus.PAUSED
        sched.updated_at = datetime.now(timezone.utc)
        self._cancel_timer(schedule_id)
        sf = _sf(client_id)
        if sf:
            threading.Thread(target=self._update_schedule_in_db, args=(sf, sched), daemon=True).start()
        return sched

    def resume_schedule(self, client_id: str, schedule_id: str) -> Optional[ScheduleConfig]:
        self._load_cache(client_id)
        sched = _schedules.get(schedule_id)
        if not sched:
            return None
        sched.status = ScheduleStatus.ACTIVE
        sched.updated_at = datetime.now(timezone.utc)
        sched.next_run_at = self._compute_next_run(sched.frequency, sched.preferred_time, sched.start_date)
        self._arm_timer(client_id, sched)
        sf = _sf(client_id)
        if sf:
            threading.Thread(target=self._update_schedule_in_db, args=(sf, sched), daemon=True).start()
        return sched

    # ── Manual trigger (run now) ────────────────────────────
    def trigger_now(self, client_id: str, schedule_id: str) -> Optional[ScheduledRunHistory]:
        self._load_cache(client_id)
        sched = _schedules.get(schedule_id)
        if not sched:
            return None
        return self._execute_scheduled_run(client_id, sched)

    # ══════════════════════════════════════════════════════════
    #  Timer management
    # ══════════════════════════════════════════════════════════
    def _arm_timer(self, client_id: str, sched: ScheduleConfig) -> None:
        self._cancel_timer(sched.schedule_id)
        if sched.status != ScheduleStatus.ACTIVE:
            return
        if sched.frequency == ScheduleFrequency.ONCE and sched.total_runs > 0:
            sched.status = ScheduleStatus.EXPIRED
            return
        interval = _FREQ_SECONDS.get(sched.frequency, 86400)
        # Update next_run_at
        sched.next_run_at = datetime.now(timezone.utc) + timedelta(seconds=interval)
        t = threading.Timer(interval, self._timer_callback, args=(client_id, sched.schedule_id))
        t.daemon = True
        t.start()
        _timers[sched.schedule_id] = t

    def _cancel_timer(self, schedule_id: str) -> None:
        t = _timers.pop(schedule_id, None)
        if t:
            t.cancel()

    def _timer_callback(self, client_id: str, schedule_id: str) -> None:
        sched = _schedules.get(schedule_id)
        if not sched or sched.status != ScheduleStatus.ACTIVE:
            return
        # Check end_date
        if sched.end_date:
            try:
                end = datetime.fromisoformat(sched.end_date)
                if datetime.now(timezone.utc) > end.replace(tzinfo=timezone.utc):
                    sched.status = ScheduleStatus.EXPIRED
                    sf = _sf(client_id)
                    if sf:
                        self._update_schedule_in_db(sf, sched)
                    return
            except ValueError:
                pass
        self._execute_scheduled_run(client_id, sched)
        # Re-arm for recurring
        if sched.frequency != ScheduleFrequency.ONCE:
            self._arm_timer(client_id, sched)
        else:
            sched.status = ScheduleStatus.EXPIRED
            sf = _sf(client_id)
            if sf:
                self._update_schedule_in_db(sf, sched)

    # ══════════════════════════════════════════════════════════
    #  Core execution
    # ══════════════════════════════════════════════════════════
    def _execute_scheduled_run(self, client_id: str, sched: ScheduleConfig) -> ScheduledRunHistory:
        hist_id = f"hist-{uuid.uuid4().hex[:12]}"
        now = datetime.now(timezone.utc)
        h = ScheduledRunHistory(
            history_id=hist_id,
            schedule_id=sched.schedule_id,
            outcome=RunOutcome.RUNNING,
            triggered_at=now,
            started_at=now,
        )
        sched.history.insert(0, h)
        sched.last_run_at = now
        sched.total_runs += 1

        # Resolve job_ids to run
        job_ids = sched.job_ids if sched.job_ids else None

        try:
            run = _dm_svc.start_run(client_id, job_ids)
            h.run_id = run.run_id
            h.jobs_total = len(run.jobs)

            # Start a thread to poll and finalise
            threading.Thread(
                target=self._poll_run, args=(client_id, sched, h), daemon=True
            ).start()
        except Exception as exc:
            h.outcome = RunOutcome.FAILED
            h.completed_at = datetime.now(timezone.utc)
            h.elapsed_seconds = 0.0
            h.error_summary = str(exc)[:500]
            sched.total_failures += 1

            # Persist history + update schedule stats in DB
            sf = _sf(client_id)
            if sf:
                self._persist_history(sf, sched, h)
                self._update_schedule_in_db(sf, sched)

        return h

    def _poll_run(self, client_id: str, sched: ScheduleConfig, h: ScheduledRunHistory) -> None:
        """Poll the migration run until it finishes."""
        import time
        run_id = h.run_id
        if not run_id:
            return
        while True:
            run = _runs.get(run_id)
            if not run:
                break
            if run.status in (RunStatus.COMPLETED, RunStatus.PARTIALLY_FAILED, RunStatus.CANCELLED):
                h.completed_at = datetime.now(timezone.utc)
                h.elapsed_seconds = round((h.completed_at - h.started_at).total_seconds(), 1) if h.started_at else 0.0
                h.total_rows = run.total_rows
                h.migrated_rows = run.migrated_rows
                h.jobs_total = len(run.jobs)
                h.jobs_succeeded = sum(1 for j in run.jobs if j.status == JobStatus.COMPLETED)
                h.jobs_failed = sum(1 for j in run.jobs if j.status == JobStatus.FAILED)

                if run.status == RunStatus.COMPLETED:
                    h.outcome = RunOutcome.SUCCESS
                    sched.total_successes += 1
                elif run.status == RunStatus.PARTIALLY_FAILED:
                    h.outcome = RunOutcome.PARTIAL
                    sched.total_failures += 1
                    failed = [j for j in run.jobs if j.status == JobStatus.FAILED]
                    h.error_summary = "; ".join(
                        f"{j.source_table}: {j.error_message}" for j in failed[:5]
                    )[:2000]
                else:
                    h.outcome = RunOutcome.CANCELLED
                    sched.total_failures += 1

                # Persist history + update schedule stats in DB
                sf = _sf(client_id)
                if sf:
                    self._persist_history(sf, sched, h)
                    self._update_schedule_in_db(sf, sched)
                break
            time.sleep(3)

    # ── Compute next run ────────────────────────────────────
    @staticmethod
    def _compute_next_run(freq: ScheduleFrequency, preferred_time: str, start_date: Optional[str]) -> datetime:
        now = datetime.now(timezone.utc)

        if start_date:
            try:
                sd = datetime.fromisoformat(start_date).replace(tzinfo=timezone.utc)
                if sd > now:
                    return sd
            except ValueError:
                pass

        interval = _FREQ_SECONDS.get(freq, 86400)

        # Sub-daily frequencies: next run = now + interval (preferred_time is irrelevant)
        sub_daily = {
            ScheduleFrequency.EVERY_5_MIN, ScheduleFrequency.EVERY_15_MIN,
            ScheduleFrequency.EVERY_30_MIN, ScheduleFrequency.HOURLY,
            ScheduleFrequency.EVERY_6_HOURS, ScheduleFrequency.EVERY_12_HOURS,
        }
        if freq in sub_daily:
            return now + timedelta(seconds=interval)

        # Daily / Weekly / Monthly / Once / Cron: anchor to preferred_time
        try:
            hh, mm = preferred_time.split(":")
            base = now.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)
        except Exception:
            base = now.replace(minute=0, second=0, microsecond=0)

        if base > now:
            return base
        return base + timedelta(seconds=interval)

    # ── Get available jobs for dropdown ─────────────────────
    def get_available_jobs(self, client_id: str) -> list:
        return _dm_svc.get_jobs(client_id)
