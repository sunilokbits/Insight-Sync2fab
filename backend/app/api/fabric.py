"""Microsoft Fabric destination API – connection + validation.

Backs the snowflake_to_fabric path's destination card and the Validation
cart's workspace / lakehouse / permission checks.
"""

from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, HTTPException

from app.models.destination_model import FabricConnection
from app.api import _secrets
from app.services.fabric_service import FabricService
from app.services.type_mapping_service import TypeMappingService
from app.services.fabric_migration_service import FabricMigrationService
from app.services.fabric_validation_service import FabricValidationService
from app.services.metadata_service import MetadataService
from app.services.fabric_spark_job_service import FabricSparkJobService

logger = logging.getLogger(__name__)

router = APIRouter()
_svc = FabricService()
_types = TypeMappingService()
_migration = FabricMigrationService()
_validation = FabricValidationService()
_meta = MetadataService()
_spark_jobs = FabricSparkJobService()


@router.get("/dependencies")
def dependencies():
    """Report whether optional Fabric deps (msal, httpx) are installed."""
    return _svc.dependencies()


@router.get("/{client_id}")
def get_fabric(client_id: str):
    env = _svc.get_fabric_env(client_id)
    if not env:
        raise HTTPException(404, "No Fabric destination configured")
    # Defense in depth: never echo the service-principal secret back to the
    # browser. It is resolved from Azure Key Vault at the moment it's
    # actually needed (test/validate/discover/etc.), never read from here.
    return _secrets.redact_fabric_env_dict(env.model_dump())


@router.post("/{client_id}/connection")
def save_fabric_connection(client_id: str, conn: FabricConnection):
    conn.client_id = client_id
    try:
        env = _svc.save_fabric_connection(client_id, conn)
    except ValueError as exc:
        raise HTTPException(404, str(exc))
    return {"success": True, "fabric_env": _secrets.redact_fabric_env_dict(env.model_dump())}


@router.get("/{client_id}/items")
def list_items(client_id: str):
    """List Lakehouses + Warehouses in the workspace (populates mapping UI)."""
    return _svc.list_items(client_id)


@router.get("/{client_id}/layers")
def get_layers(client_id: str):
    """Return per-layer targets + source-schema→layer map."""
    return _svc.get_layers(client_id)


@router.put("/{client_id}/layers")
def save_layers(client_id: str, payload: dict):
    """Persist per-layer targets + layer map. Body:
    {"layer_targets": {"bronze": {item_type, item_name, target_schema}, ...},
     "layer_map": {"bronze": ["RAW","BRONZE"]}}"""
    try:
        env = _svc.save_layers(client_id, payload.get("layer_targets", {}), payload.get("layer_map", {}))
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"success": True, "layer_targets": {k: v.model_dump() for k, v in env.layer_targets.items()}}


@router.get("/{client_id}/control/status")
def control_status(client_id: str):
    """Report which LH_Control metadata tables already exist."""
    return _svc.control_status(client_id)


@router.post("/{client_id}/clean-all-layers")
def clean_all_layers(client_id: str):
    """DANGER ZONE: delete every Delta table under Bronze, Silver and
    Control (LH_Control) — used by the Settings page's 'Clean All Data'
    button. Does not delete the Lakehouse items themselves, only their
    table data, so layer targets remain configured. Returns a per-layer
    breakdown of what was deleted/failed."""
    return _svc.clean_all_layers(client_id)


@router.post("/{client_id}/control/init")
def control_init(client_id: str):
    """Eagerly create all LH_Control metadata tables (idempotent) so they
    don't have to wait for each one's first real write."""
    result = _svc.init_control_tables(client_id)
    if not result.get("success") and not result.get("tables"):
        raise HTTPException(400, result.get("message", "Could not initialize LH_Control."))
    return result


@router.post("/{client_id}/control/drop-legacy")
def control_drop_legacy(client_id: str):
    """Drop the legacy UPPER_CASE Delta tables from LH_Control.

    Safe to call once after the naming-convention migration.
    Tables that don't exist are silently skipped."""
    from app.services.control_store import ControlStore
    _legacy = [
        "TABLE_JOBS", "WATERMARKS", "JOB_SCHEDULES",
        "MOVEMENT_RUN_HISTORY", "SCHEDULE_HISTORY",
        "VALIDATION_PLANS", "VALIDATION_HISTORY",
    ]
    cs = ControlStore()
    result = cs.drop_tables(client_id, _legacy)
    return result


@router.post("/{client_id}/test")
def test_fabric(client_id: str, conn: Optional[FabricConnection] = None):
    """Test the saved (or supplied) Fabric connection."""
    if conn is not None:
        conn.client_id = client_id
    return _svc.test_connection(client_id, override=conn)


@router.post("/{client_id}/validate")
def validate_fabric(client_id: str, conn: Optional[FabricConnection] = None):
    """Validate workspace, lakehouse and permissions."""
    if conn is not None:
        conn.client_id = client_id
    return _svc.validate(client_id, override=conn)


# ── Type-mapping (conversion) for snowflake→fabric ────────────────

@router.post("/{client_id}/map-columns")
def map_columns(client_id: str, payload: dict):
    """Map a list of Snowflake column dicts to Fabric types.

    Body: {"path_key": "snowflake_to_fabric", "columns": [...]}
    """
    path_key = payload.get("path_key", "snowflake_to_fabric")
    columns = payload.get("columns", [])
    return {"columns": _types.map_columns(path_key, columns)}


# ── Data migration (Snowflake → Fabric OneLake) ───────────────────

@router.post("/{client_id}/migration/plan")
def migration_plan(client_id: str, payload: dict):
    """Build a migration plan. Body: {"tables": [{database, schema, table}]}"""
    try:
        return _migration.build_plan(client_id, payload.get("tables", []))
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Plan failed: {exc}")


@router.post("/{client_id}/migration/run")
def migration_run(client_id: str, payload: dict):
    """Execute the (flat, legacy) migration. Body: {"tables": [...], "row_limit": int}"""
    tables = payload.get("tables", [])
    row_limit = int(payload.get("row_limit", 100000))
    return _migration.run(client_id, tables, row_limit=row_limit)


# ── Bronze ingestion (medallion, full + incremental → Delta) ──────

@router.post("/{client_id}/bronze/ingest")
def bronze_ingest(client_id: str, payload: dict):
    """Migrate RAW/BRONZE source tables into the Fabric Bronze Lakehouse
    as Delta. Body: {"tables":[{database,schema,table}], "load_type":
    "full|incremental", "incremental_column": str, "primary_key": str}"""
    return _migration.ingest_bronze(
        client_id,
        payload.get("tables", []),
        load_type=payload.get("load_type", "full"),
        incremental_column=payload.get("incremental_column") or None,
        primary_key=payload.get("primary_key") or None,
    )


@router.get("/{client_id}/watermarks")
def get_watermarks(client_id: str):
    """Return stored incremental watermarks per source table."""
    return {"watermarks": _migration.get_watermarks(client_id)}


# ── Enterprise medallion job: Bronze + Silver in one run ──────────

@router.post("/{client_id}/job/run")
def job_run(client_id: str, payload: dict):
    """Run the medallion job (Bronze landing + Delta + Silver build) under
    one tracked run_id. Body: {"tables":[{database,schema,table}],
    "load_type":"full|incremental", "incremental_column": str,
    "primary_key": str, "build_silver": bool}"""
    return _migration.run_job(
        client_id,
        payload.get("tables", []),
        load_type=payload.get("load_type", "full"),
        incremental_column=payload.get("incremental_column") or None,
        primary_key=payload.get("primary_key") or None,
        build_silver=bool(payload.get("build_silver", True)),
        # Optional: lets the page poll /job/active?run_id=… while this
        # synchronous call is still running. Validated in the service.
        run_id=payload.get("run_id") or None,
    )


@router.get("/{client_id}/job/runs")
def job_runs(client_id: str):
    """Return medallion job run history (per run_id, date-stamped)."""
    return {"runs": _migration.get_runs(client_id)}


# ── Fabric Spark engine (native distributed compute, alternate to the
#    pandas-based /job/run above) ──────────────────────────────────

@router.get("/{client_id}/job/spark-ready")
def job_spark_ready(client_id: str):
    """Best-effort pre-flight check before offering 'Run via Fabric Spark'
    (workspace reachable + permissions). Cannot confirm Spark capacity or
    the Snowflake connector library from the control-plane API alone."""
    return _spark_jobs.check_ready(client_id)


@router.post("/{client_id}/job/run-spark")
def job_run_spark(client_id: str, payload: dict):
    """Trigger the medallion job on native Fabric Spark compute instead of
    the pandas engine. Body: {"tables":[{database,schema,table}],
    "load_type":"full|incremental", "incremental_column": str,
    "primary_key": str, "build_silver": bool}. Returns immediately once
    triggered — progress tracks the same way as /job/run via LH_Control."""
    return _spark_jobs.run_medallion_spark(
        client_id,
        payload.get("tables", []),
        load_type=payload.get("load_type", "full"),
        incremental_column=payload.get("incremental_column") or None,
        primary_key=payload.get("primary_key") or None,
        build_silver=bool(payload.get("build_silver", True)),
    )


@router.get("/{client_id}/job/spark-status/{run_id}")
def job_spark_status(client_id: str, run_id: str):
    """Poll Fabric's own job-instance status for a Spark-triggered run, as
    a safety net in case the notebook crashed before writing its own
    final status into LH_Control."""
    return _spark_jobs.poll_spark_run(client_id, run_id)


@router.get("/{client_id}/job/spark-notebook/export")
def job_spark_notebook_export(client_id: str):
    """Download the generated medallion Spark notebook (.ipynb) so it can
    be manually created/imported once in the Fabric UI — the workaround
    for tenants that block service-principal writes to item definitions
    (HTTP 403 FeatureNotAvailable on notebook create/update). After a
    manual one-time import, 'Run via Fabric Spark' will reuse that
    notebook automatically."""
    from fastapi.responses import JSONResponse
    data = _spark_jobs.export_notebook()
    return JSONResponse(
        content=data["notebook"],
        headers={"Content-Disposition": f'attachment; filename="{data["display_name"]}.ipynb"'},
    )


@router.get("/{client_id}/job/active")
def job_active(client_id: str, run_id: str | None = None):
    """Return the most recent RUNNING job run, or null if none is active.
    Used by the Data Migration page to restore status on navigation-back,
    and by the Monitoring page's live status widget.

    If ``run_id`` is supplied, the response is scoped to that specific run
    instead of "whatever is currently active" — this is what the UI uses
    once it knows the run_id it just triggered, so a stray/older run (e.g.
    one still settling due to LH_Control read lag, or briefly stuck before
    its own reconciliation catches up) can never be mistaken for the run
    the user is actually watching. Without this, polling could pick up an
    unrelated run, see it finish, and stop tracking before the just-
    triggered run's own progress/result was ever shown."""
    runs = _meta.get_recent_run_ids(client_id, limit=10)
    # Reconcile ALL still-RUNNING Fabric Spark runs (not just the one we'd
    # otherwise pick as "active") against LH_Control's own table-level
    # results before deciding what's active. Without this, an old stuck
    # run whose notebook actually finished (but whose final job_run write
    # never landed — kernel timeout, crash, dropped connection) can keep
    # masking a brand-new run that was just triggered, making the UI show
    # stale "in progress" data from a run that isn't the one the user just
    # started. Runs on every poll — cheap no-op once already finalized.
    running_spark = [r for r in runs if r.get("status") == "RUNNING" and r.get("engine") == "fabric_spark"]
    if running_spark:
        for r in running_spark:
            try:
                _spark_jobs.poll_spark_run(client_id, r["run_id"])
            except Exception as exc:  # noqa: BLE001
                logger.warning("Fabric Spark reconciliation failed for run %s: %s", r["run_id"], exc)
        runs = _meta.get_recent_run_ids(client_id, limit=10)

    if run_id:
        target = next((r for r in runs if r.get("run_id") == run_id), None)
        if not target:
            # The run isn't visible in LH_Control yet — e.g. it was just
            # triggered and the row hasn't propagated. Report "still
            # pending" rather than falling back to some other run's data.
            return {"active": True, "run": None, "tables": [], "pending": True}
        tables = _meta.get_run_tables(client_id, target["run_id"])
        return {"active": target.get("status") == "RUNNING", "run": target, "tables": tables}

    active = next((r for r in runs if r.get("status") == "RUNNING"), None)
    if active:
        tables = _meta.get_run_tables(client_id, active["run_id"])
        return {"active": True, "run": active, "tables": tables}
    # Check last completed run (so page can show final result + per-table/layer detail too)
    last = runs[0] if runs else None
    tables = _meta.get_run_tables(client_id, last["run_id"]) if last else []
    return {"active": False, "run": last, "tables": tables}


# ── Data validation / reconciliation (Snowflake ↔ Fabric) ─────────

@router.get("/{client_id}/validation/migrated-tables")
def validation_migrated_tables(client_id: str):
    """Ground-truth list of upper-cased table names that currently exist
    in the Fabric Bronze layer (live directory listing, not run history).
    Used by the Validation cart to only offer tables that can actually be
    validated, instead of every source table."""
    return {"tables": _validation.list_migrated_tables(client_id)}


@router.post("/{client_id}/validation/run")
def validation_run(client_id: str, payload: dict):
    """Reconcile migrated tables. Body:
    {"tables": [{database,schema,table}], "validation_type": "full|row_count|schema",
     "sample_pct": int, "run_id": str (optional — link to a job run)}"""
    return _validation.run(
        client_id,
        payload.get("tables", []),
        validation_type=payload.get("validation_type", "full"),
        sample_pct=int(payload.get("sample_pct", 100)),
        run_id=payload.get("run_id") or None,
    )


@router.get("/{client_id}/validation/history")
def validation_history(client_id: str, date_from: str = None, date_to: str = None):
    return {"history": _validation.history(client_id, date_from, date_to)}


@router.delete("/{client_id}/validation/history")
def delete_validation_history_run(client_id: str, run_at: str):
    """Remove a single validation history record, matched by its exact
    run_at timestamp. Used to clean up stale/erroneous entries (e.g. a
    validation run against a table that was later found to have never
    been migrated / was wiped by 'Clean All Data')."""
    ok = _validation.delete_history_run(client_id, run_at)
    if not ok:
        raise HTTPException(404, "No matching validation history record found.")
    return {"success": True}


@router.get("/{client_id}/validation/active")
def validation_active(client_id: str):
    """Return the most recent RUNNING validation, or the last completed one.
    Used by the Validation page to restore status on navigation-back."""
    from app.services.control_store import ControlStore, METADATA_VALIDATION_RESULT
    cs = ControlStore()
    rows = cs.read_rows(client_id, METADATA_VALIDATION_RESULT)
    if not rows:
        return {"active": False, "run": None}
    # Check history for a RUNNING validation batch
    hist = _validation.history(client_id)
    running = next((h for h in hist if h.get("success") is None), None)
    if running:
        return {"active": True, "run": running}
    last = hist[0] if hist else None
    return {"active": False, "run": last}


# ── Validation Plans (named, reusable table selections) ───────────

@router.get("/{client_id}/validation/plans")
def validation_plans(client_id: str):
    return {"plans": _validation.list_plans(client_id)}


@router.post("/{client_id}/validation/plans")
def create_validation_plan(client_id: str, payload: dict):
    """Body: {"name": str, "tables": [{database,schema,table}]}"""
    return _validation.create_plan(client_id, payload.get("name", "Untitled plan"), payload.get("tables", []))


@router.delete("/{client_id}/validation/plans/{plan_id}")
def delete_validation_plan(client_id: str, plan_id: str):
    if not _validation.delete_plan(client_id, plan_id):
        raise HTTPException(404, "Plan not found")
    return {"success": True}


# ── Run-ID Metadata (job_run / job_run_table / validation_result) ──

@router.post("/{client_id}/metadata/init")
def metadata_init(client_id: str):
    """Create all three metadata tables in LH_Control (idempotent)."""
    return _meta.create_metadata_tables_if_not_exists(client_id)


@router.post("/{client_id}/metadata/compact")
def metadata_compact(client_id: str):
    """Compact + vacuum LH_Control's metadata Delta tables (job_run,
    job_run_table, validation_result). Run this if the Data Migration /
    Monitoring pages start feeling slow after a long session — these
    tables are written one row at a time on every status update, and
    without periodic compaction their transaction logs accumulate many
    small commits that make every read progressively slower."""
    return {"results": _meta.compact_tables(client_id)}


@router.get("/{client_id}/metadata/runs")
def metadata_runs(client_id: str, limit: int = 50):
    """List recent job runs ordered by latest execution, for the Run ID dropdown."""
    runs = _meta.get_recent_run_ids(client_id, limit=limit)
    return {"runs": runs}


@router.get("/{client_id}/metadata/runs/{run_id}")
def metadata_run_detail(client_id: str, run_id: str):
    """Full detail for one run: batch summary, table execution status, validation results."""
    return _meta.get_run_summary(client_id, run_id)


@router.get("/{client_id}/metadata/runs/{run_id}/tables")
def metadata_run_tables(client_id: str, run_id: str):
    """Table-level execution records for one run."""
    return {"tables": _meta.get_run_tables(client_id, run_id)}


@router.get("/{client_id}/metadata/runs/{run_id}/validations")
def metadata_run_validations(client_id: str, run_id: str):
    """Validation results linked to a run_id."""
    return {"validations": _meta.get_validation_results_by_run_id(client_id, run_id)}


# ── Data Movement (Snowflake → Fabric): source/target config, object
# selection, execution, monitoring, retries, reporting ────────────────

@router.post("/{client_id}/movement/run")
def movement_run(client_id: str, payload: dict):
    """Execute a Data Movement run. Body: {"tables":[{database,schema,table,
    load_type?,incremental_column?,primary_key?}], "load_type":"full|incremental",
    "incremental_column": str, "primary_key": str, "build_silver": bool,
    "max_retries": int, "retry_backoff_seconds": float}. Per-table
    load_type/incremental_column/primary_key (e.g. sourced from the saved
    Job Configuration) override the batch-level defaults for that table."""
    return _migration.run_data_movement(
        client_id,
        payload.get("tables", []),
        load_type=payload.get("load_type", "full"),
        incremental_column=payload.get("incremental_column") or None,
        primary_key=payload.get("primary_key") or None,
        build_silver=bool(payload.get("build_silver", True)),
        max_retries=int(payload.get("max_retries", 2)),
        retry_backoff_seconds=float(payload.get("retry_backoff_seconds", 2.0)),
    )


@router.get("/{client_id}/movement/runs")
def movement_runs(client_id: str):
    """Return Data Movement execution history (reporting/monitoring)."""
    return {"runs": _migration.get_movement_runs(client_id)}


# ── Job Configuration (Fabric): per-table job list ────────────────

@router.get("/{client_id}/table-jobs")
def get_table_jobs(client_id: str):
    return {"table_jobs": _svc.get_table_jobs(client_id)}


@router.put("/{client_id}/table-jobs")
def save_table_jobs(client_id: str, payload: dict):
    """Persist the per-table job list. Body: {"table_jobs": [{...}]}"""
    try:
        jobs = _svc.save_table_jobs(client_id, payload.get("table_jobs", []))
    except ValueError as exc:
        raise HTTPException(404, str(exc))
    return {"success": True, "table_jobs": jobs}


# ── Conversion overrides (Fabric type-mapping per-column) ──────────

@router.get("/{client_id}/conversion/overrides")
def get_conversion_overrides(client_id: str):
    return {"overrides": _svc.get_type_overrides(client_id)}


@router.put("/{client_id}/conversion/override")
def save_conversion_override(client_id: str, payload: dict):
    """Body: {"schema_name","table_name","column_name","target_type"}"""
    try:
        overrides = _svc.set_type_override(
            client_id, payload["schema_name"], payload["table_name"],
            payload["column_name"], payload["target_type"],
        )
    except ValueError as exc:
        raise HTTPException(404, str(exc))
    except KeyError as exc:
        raise HTTPException(400, f"Missing field: {exc}")
    return {"success": True, "overrides": overrides}
