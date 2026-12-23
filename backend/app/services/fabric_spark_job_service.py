"""Orchestrates the medallion pipeline on native Fabric Spark compute
(instead of the single-threaded pandas engine in
``fabric_migration_service.py``).

Design: this service never moves data itself. It only:

  1. Marks a run RUNNING in LH_Control (``job_run``) immediately, so the
     existing Live Job Status UI / ``/job/active`` endpoint picks it up
     right away — identical contract to the pandas engine.
  2. Ensures the medallion Spark notebook exists/is up to date in the
     Fabric workspace.
  3. Triggers a RunNotebook job instance with the run's parameters
     (tables, load type, Snowflake credentials).
  4. Persists a local run_id → job_instance_id mapping so the status
     endpoint can poll Fabric's own job orchestration as a safety net.

The notebook itself writes its Bronze/Silver data AND its own
``job_run``/``job_run_table`` status rows directly into LH_Control — so
once triggered, the rest of the UI needs no Spark-specific handling.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from app.engine import fabric_connector as fabric
from app.engine import fabric_spark_connector as spark_fabric
from app.engine.fabric_spark_notebook import build_notebook
from app.engine.fabric_spark_connector import NOTEBOOK_DISPLAY_NAME
from app.models.source_model import SourceType
from app.services.client_service import ClientService
from app.services.metadata_service import MetadataService
from app.services.control_store import CONTROL_LAYER
from app.services import keyvault_service

logger = logging.getLogger(__name__)

_STORE_DIR = Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))
_SQL_SOURCE_TYPES = (SourceType.AZURE_SQL, SourceType.SQL_SERVER, SourceType.AZURE_SYNAPSE)
# Snowflake via the Snowflake Spark connector; SQL family via the JDBC driver
# that ships with the Fabric Spark runtime.
_ANALYTICS_SOURCE_TYPES = (SourceType.SNOWFLAKE, *_SQL_SOURCE_TYPES)

# Throttles the LIVE Fabric job-instance-status call in poll_spark_run() —
# that call is a real network round-trip to the Fabric REST API (on top of
# LH_Control reads) and, while a job is genuinely still running, would
# otherwise fire on EVERY /job/active request: the 5s active-run tracker
# AND the ambient safety-net poller, from every open tab, for the entire
# duration of the run. Keyed on (client_id, run_id); once a real poll has
# been done, further calls within the TTL window reuse that outcome
# instead of hitting Fabric again.
_POLL_THROTTLE: dict[tuple, float] = {}
_POLL_THROTTLE_LOCK = threading.Lock()
_POLL_THROTTLE_SECS = 15.0


class FabricSparkJobService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._meta = MetadataService(self._clients)

    # ── config resolution (mirrors FabricMigrationService, kept
    #    independent so this service has no private cross-class coupling) ──
    def _cfg(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        return cfg

    def _source(self, client_id: str):
        """The active path's source (cfg.source_type) first, else any supported one."""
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
            raise ValueError("No Snowflake, Azure SQL, SQL Server or Synapse source configured. "
                             "Set it up on the Connection page.")
        return src.connection

    _snowflake_source = _source  # back-compat alias

    @staticmethod
    def _source_params(client_id: str, sconn) -> dict:
        """Notebook parameters for the source connection (blank for the other kind)."""
        src_type = getattr(sconn.source_type, "value", sconn.source_type) or "snowflake"
        password = keyvault_service.resolve_source_password(client_id, src_type, sconn.password) or ""
        is_sql = sconn.source_type in _SQL_SOURCE_TYPES
        return {
            "source_type": src_type,
            "sf_account": "" if is_sql else (sconn.account or ""),
            "sf_user": "" if is_sql else (sconn.username or ""),
            "sf_password": "" if is_sql else password,
            "sf_database": "" if is_sql else (sconn.database or ""),
            "sf_warehouse": "" if is_sql else (sconn.warehouse or ""),
            "sf_role": "" if is_sql else (sconn.role or ""),
            "sql_host": sconn.host if is_sql else "",
            "sql_port": str(sconn.port or 1433) if is_sql else "1433",
            "sql_database": sconn.database if is_sql else "",
            "sql_user": sconn.username if is_sql else "",
            "sql_password": password if is_sql else "",
        }

    def _fabric_conn(self, client_id: str):
        cfg = self._cfg(client_id)
        if not cfg.fabric_env:
            raise ValueError("No Fabric destination configured. Set it up on the Connection page.")
        try:
            return keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    def _layer_target(self, client_id: str, layer: str) -> dict:
        fab = self._fabric_conn(client_id)
        env = self._cfg(client_id).fabric_env
        lt = (env.layer_targets or {}).get(layer) if env else None
        if lt and lt.item_name:
            it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
            return fabric.resolve_item_target(fab, it, lt.item_name)
        return fabric.resolve_target(fab)

    # ── local run→job-instance mapping (for status polling) ──
    def _spark_runs_path(self, client_id: str) -> Path:
        return _STORE_DIR / f"fabric_spark_runs_{client_id}.json"

    def _load_spark_runs(self, client_id: str) -> dict:
        fp = self._spark_runs_path(client_id)
        if not fp.exists():
            return {}
        try:
            return json.loads(fp.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            return {}

    def _save_spark_run(self, client_id: str, run_id: str, record: dict) -> None:
        runs = self._load_spark_runs(client_id)
        runs[run_id] = record
        try:
            self._spark_runs_path(client_id).write_text(json.dumps(runs, indent=2, default=str), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not persist Fabric Spark run mapping: %s", exc)

    # ── pre-flight check ──
    def check_ready(self, client_id: str) -> dict:
        """Best-effort readiness check the UI can call before offering the
        'Run via Fabric Spark' button (workspace reachable + permissions).
        Cannot confirm Spark capacity or the Snowflake connector library."""
        try:
            fab = self._fabric_conn(client_id)
        except ValueError as exc:
            return {"success": False, "message": str(exc)}
        return spark_fabric.check_workspace_ready(fab)

    def export_notebook(self) -> dict:
        """Return the generated notebook (.ipynb) as a plain dict so a user
        can manually create/import a Notebook item named
        NOTEBOOK_DISPLAY_NAME via the Fabric UI — the one-time workaround
        for tenants that block service-principal item-definition writes."""
        return {"display_name": NOTEBOOK_DISPLAY_NAME, "notebook": build_notebook()}

    # ── notebook lifecycle ──
    def ensure_notebook(self, client_id: str) -> dict:
        fab = self._fabric_conn(client_id)
        try:
            workspace_id = fabric.resolve_workspace_id(fab)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": f"Could not resolve Fabric workspace: {exc}"}
        result = spark_fabric.ensure_notebook(fab, workspace_id, NOTEBOOK_DISPLAY_NAME)
        if result.get("success"):
            result["workspace_id"] = workspace_id
        return result

    def _resolve_notebook_item(self, client_id: str, fab, workspace_id: str) -> dict:
        """Get a runnable notebook item_id, tolerating tenants where the
        service principal can list/read items but is blocked (e.g. HTTP 403
        FeatureNotAvailable) from creating/updating an item's *definition*.

        Strategy:
          1. Try the full create-or-update flow (keeps the notebook's code
             in sync with the latest generated pipeline on every run).
          2. If that fails, fall back to a read-only lookup by name — if a
             notebook with the expected display name already exists (e.g.
             manually created/pasted once via the Fabric UI), reuse it and
             just log a warning that its code may be stale.
          3. Only raise if neither path finds a usable notebook — with an
             actionable message pointing at the manual-setup fallback.
        """
        nb = spark_fabric.ensure_notebook(fab, workspace_id, NOTEBOOK_DISPLAY_NAME)
        if nb.get("success"):
            return nb

        create_err = nb.get("message", "unknown error")
        lookup = spark_fabric.find_notebook(fab, workspace_id, NOTEBOOK_DISPLAY_NAME)
        if lookup.get("success") and lookup.get("found"):
            logger.warning(
                "Could not update Fabric Spark notebook definition (%s) — "
                "reusing existing notebook '%s' as-is. If the pipeline logic "
                "changed since it was last manually imported, re-export and "
                "re-paste it via the Fabric UI.",
                create_err, NOTEBOOK_DISPLAY_NAME,
            )
            return {"success": True, "item_id": lookup["item_id"], "created": False, "reused_existing": True}

        raise RuntimeError(
            f"Could not create/update the Fabric Spark notebook ({create_err}). "
            f"This tenant appears to block service-principal write access to item "
            f"definitions. Fix: download the notebook via "
            f"'Export Spark Notebook' and manually create/import a Notebook named "
            f"'{NOTEBOOK_DISPLAY_NAME}' in the Fabric workspace once — after that, "
            f"runs will use the existing notebook automatically."
        )

    # ── run + poll ──
    def run_medallion_spark(
        self,
        client_id: str,
        items: list[dict],
        load_type: str = "full",
        incremental_column: Optional[str] = None,
        primary_key: Optional[str] = None,
        build_silver: bool = True,
    ) -> dict:
        """Trigger the medallion pipeline on Fabric Spark for the given
        tables. Returns immediately once the job is *triggered* — progress
        is then tracked the same way as the pandas engine, via LH_Control
        job_run/job_run_table (written by the notebook itself)."""
        run_id = MetadataService.generate_run_id()
        started_at = datetime.now(timezone.utc).isoformat()

        # Mark RUNNING immediately so the Live Job Status card goes live
        # the instant the user clicks — even before Fabric schedules the job.
        self._meta.start_job_run(client_id, run_id, len(items), load_type=load_type,
                                  build_silver=build_silver, engine="fabric_spark")

        try:
            sconn = self._source(client_id)
            fab = self._fabric_conn(client_id)
            bronze_target = self._layer_target(client_id, "bronze")
            silver_target = self._layer_target(client_id, "silver") if build_silver else {}
            control_target = self._layer_target(client_id, CONTROL_LAYER)
            workspace_id = fabric.resolve_workspace_id(fab)

            nb = self._resolve_notebook_item(client_id, fab, workspace_id)
            item_id = nb["item_id"]

            params = {
                "run_id": run_id,
                "client_id": client_id,
                "tables_json": json.dumps(items),
                "load_type": load_type,
                "incremental_column": incremental_column or "",
                "primary_key": primary_key or "",
                "build_silver": "true" if build_silver else "false",
                **self._source_params(client_id, sconn),
                "bronze_workspace_id": bronze_target["workspace_id"],
                "bronze_item_id": bronze_target["item_id"],
                "silver_workspace_id": silver_target.get("workspace_id", ""),
                "silver_item_id": silver_target.get("item_id", ""),
                "control_workspace_id": control_target["workspace_id"],
                "control_item_id": control_target["item_id"],
            }

            trigger = spark_fabric.run_notebook(fab, workspace_id, item_id, params)
            if not trigger.get("success"):
                raise RuntimeError(trigger.get("message", "Could not trigger the Fabric Spark notebook run."))

            job_instance_id = trigger["job_instance_id"]
            self._save_spark_run(client_id, run_id, {
                "job_instance_id": job_instance_id,
                "workspace_id": workspace_id,
                "item_id": item_id,
                "started_at": started_at,
                "total_tables": len(items),
            })
            reused_note = (
                " (using a manually-imported notebook — code sync via API is blocked on this tenant)"
                if nb.get("reused_existing") else ""
            )
            return {
                "success": True, "run_id": run_id, "job_instance_id": job_instance_id,
                "engine": "fabric_spark",
                "message": f"Fabric Spark job triggered for {len(items)} table(s){reused_note}. "
                           f"Track progress in Live Job Status.",
            }
        except Exception as exc:  # noqa: BLE001
            logger.warning("Fabric Spark job trigger failed for run %s: %s", run_id, exc)
            # Don't leave the UI stuck on RUNNING — finalize as FAILED immediately.
            self._meta.complete_job_run(
                client_id, run_id, success_count=0, failed_count=len(items),
                started_at=started_at, message=f"Failed to trigger Fabric Spark job: {exc}",
                engine="fabric_spark",
            )
            return {"success": False, "run_id": run_id, "engine": "fabric_spark", "message": str(exc)}

    def _reconcile_from_control_rows(self, client_id: str, run_id: str) -> bool:
        """Finalize a RUNNING fabric_spark job_run using ONLY LH_Control's own
        job_run_table rows — no dependency on the local run_id→job_instance
        mapping file or a live Fabric API call. This is the primary safety
        net: if the notebook actually finished writing every table's
        terminal status (and, when build_silver was requested, every
        successful bronze table's terminal silver status too) but its very
        last job_run write never landed (kernel timeout, crash, or a
        dropped connection right at the end), this catches and finalizes
        it on the next poll — even if the local mapping file was lost
        (e.g. across a server restart) or Fabric's own job-instance API is
        unreachable.

        Returns True if the run is now terminal (either just finalized
        here, or already was), False if it genuinely still looks in
        progress (not all tables have reached a terminal status yet).
        """
        runs = self._meta.get_recent_run_ids(client_id, limit=50)
        batch = next((r for r in runs if r.get("run_id") == run_id), None)
        if not batch:
            return False
        if batch.get("status") != "RUNNING":
            return True  # already finalized

        total_tables = int(batch.get("total_tables") or 0)
        if total_tables <= 0:
            return False

        table_rows = self._meta.get_run_tables(client_id, run_id)
        bronze = {
            r["source_fqn"]: r for r in table_rows
            if r.get("layer") == "bronze" and (r.get("status") or "").upper() in ("SUCCESS", "FAILED")
        }
        if len(bronze) < total_tables:
            return False  # still legitimately in progress

        if batch.get("build_silver"):
            silver_done = {
                r["source_fqn"] for r in table_rows
                if r.get("layer") == "silver" and (r.get("status") or "").upper() in ("SUCCESS", "FAILED")
            }
            bronze_success_fqns = {
                fqn for fqn, r in bronze.items() if (r.get("status") or "").upper() == "SUCCESS"
            }
            if not bronze_success_fqns.issubset(silver_done):
                return False  # silver step still in progress for at least one table

        success_count = sum(1 for r in bronze.values() if (r.get("status") or "").upper() == "SUCCESS")
        failed_count = total_tables - success_count
        self._meta.complete_job_run(
            client_id, run_id, success_count=success_count, failed_count=failed_count,
            started_at=batch.get("started_at", ""),
            message=(
                "Reconciled from LH_Control's own table-level results — the notebook's "
                "final batch status write was never detected (kernel timeout, crash, or "
                "a dropped connection right at the end)."
            ),
            engine="fabric_spark",
        )
        return True

    def poll_spark_run(self, client_id: str, run_id: str) -> dict:
        """Poll Fabric's own job-instance status as a safety net — if the
        notebook crashed before it could write its own final status (or
        finished successfully but its last write to LH_Control never
        landed — e.g. a Delta commit delay or a dropped connection right
        at the end), this catches it so the UI doesn't hang on RUNNING
        forever. Handles ALL terminal Fabric states, including
        'Completed' — not just failure states."""
        # Primary check — purely LH_Control-based, works even if the local
        # run→job-instance mapping was lost or Fabric's API is unreachable.
        if self._reconcile_from_control_rows(client_id, run_id):
            return {"found": True, "fabric_status": "reconciled_from_control_rows", "run_id": run_id}

        runs = self._load_spark_runs(client_id)
        mapping = runs.get(run_id)
        if not mapping:
            return {"found": False, "message": "No Fabric Spark run mapping found for this run_id."}

        # Still genuinely running per LH_Control — only actually hit Fabric's
        # live job-instance API at most once every _POLL_THROTTLE_SECS for
        # this run, regardless of how many /job/active requests land in the
        # meantime (5s active tracker + 20s ambient poller + any other open
        # tab all funnel through here).
        throttle_key = (client_id, run_id)
        now = time.monotonic()
        with _POLL_THROTTLE_LOCK:
            last = _POLL_THROTTLE.get(throttle_key, 0.0)
            if now - last < _POLL_THROTTLE_SECS:
                return {"found": True, "fabric_status": None, "run_id": run_id, "throttled": True}
            _POLL_THROTTLE[throttle_key] = now

        fab = self._fabric_conn(client_id)
        status = spark_fabric.get_job_instance(
            fab, mapping["workspace_id"], mapping["item_id"], mapping["job_instance_id"])
        if not status.get("success"):
            return {"found": True, "fabric_status": None, "message": status.get("message")}

        fabric_status = status.get("status")
        if fabric_status in ("Completed", "Failed", "Cancelled", "Deduped"):
            # Safety net: Fabric says the job instance reached a terminal
            # state. If LH_Control still shows RUNNING, the notebook's own
            # final job_run write didn't land — force-finalize here using
            # whatever per-table results the notebook did manage to write.
            active = self._meta.get_recent_run_ids(client_id, limit=10)
            row = next((r for r in active if r.get("run_id") == run_id), None)
            if row and row.get("status") == "RUNNING":
                table_rows = self._meta.get_run_tables(client_id, run_id)
                success_count = sum(1 for t in table_rows if (t.get("status") or "").upper() == "SUCCESS")
                failed_count = sum(1 for t in table_rows if (t.get("status") or "").upper() == "FAILED")
                total = mapping.get("total_tables", 0)
                if not table_rows:
                    # Notebook never wrote a single per-table row — fall
                    # back to Fabric's own completion signal so a genuine
                    # successful run doesn't get reported as 0/0 failed.
                    if fabric_status == "Completed":
                        success_count, failed_count = total, 0
                    else:
                        success_count, failed_count = 0, total
                self._meta.complete_job_run(
                    client_id, run_id, success_count=success_count, failed_count=failed_count,
                    started_at=mapping.get("started_at", ""),
                    message=(
                        f"Fabric Spark job instance finished with status '{fabric_status}' "
                        f"(reconciled from Fabric's own job status — the notebook's final "
                        f"LH_Control update was not detected)."
                    ),
                    engine="fabric_spark",
                )
        return {"found": True, "fabric_status": fabric_status, "run_id": run_id}
