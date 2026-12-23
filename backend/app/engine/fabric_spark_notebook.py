"""Builds the parameterised PySpark notebook (.ipynb) that runs the
medallion (Bronze + Silver) pipeline natively on Fabric Spark compute.

This is the Spark-native counterpart to
``fabric_migration_service.run_job()``. It reads Snowflake tables via the
Snowflake Spark connector, lands raw Parquet + Bronze Delta, builds Silver
from the in-memory Bronze DataFrame (no OneLake re-read), and writes run
status directly into the same LH_Control ``job_run`` / ``job_run_table``
Delta tables the pandas engine uses — so the existing Live Job Status UI
and ``/job/active`` endpoint work unchanged for Spark-triggered runs too.

NOTE: the target Fabric workspace's Spark environment must have the
Snowflake Spark connector (``net.snowflake.spark.snowflake`` +
``net.snowflake:snowflake-jdbc``) available as a custom library. This
cannot be verified from the control-plane REST API — if the notebook run
fails with a "data source not found" style error, that is almost always
the cause.
"""

from __future__ import annotations

import json
from typing import Optional


def _code_cell(source: str, tags: list | None = None) -> dict:
    cell = {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {"tags": tags or []},
        "outputs": [],
        "source": source.splitlines(keepends=True),
    }
    return cell


def _md_cell(text: str) -> dict:
    return {"cell_type": "markdown", "metadata": {}, "source": text.splitlines(keepends=True)}


_PARAMS_CELL = """\
# Parameters — overridden per-run by the Fabric Job Scheduler (RunNotebook
# executionData.parameters). Defaults here only matter for manual testing.
run_id = ""
client_id = ""
tables_json = "[]"
load_type = "full"
incremental_column = ""
primary_key = ""
build_silver = "true"
sf_account = ""
sf_user = ""
sf_password = ""
sf_database = ""
sf_warehouse = ""
sf_role = ""
source_type = "snowflake"
sql_host = ""
sql_port = "1433"
sql_database = ""
sql_user = ""
sql_password = ""
bronze_workspace_id = ""
bronze_item_id = ""
silver_workspace_id = ""
silver_item_id = ""
control_workspace_id = ""
control_item_id = ""
"""

_SETUP_CELL = """\
import json
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

tables = json.loads(tables_json)
do_silver = str(build_silver).strip().lower() in ("true", "1", "yes")

def _table_load_cfg(it):
    '''Each table item carries its own load_type/incremental_column/
    primary_key (as configured in Job Configuration) -- fall back to the
    run-level defaults only when an item doesn't specify them.'''
    t_load_type = it.get("load_type") or load_type
    t_incremental_column = it.get("incremental_column") or incremental_column
    t_primary_key = it.get("primary_key") if it.get("primary_key") is not None else primary_key
    t_pk_cols = [c.strip() for c in (t_primary_key or "").split(",") if c.strip()]
    t_is_incremental = (t_load_type == "incremental") and bool(t_incremental_column)
    return t_is_incremental, t_incremental_column, t_pk_cols

def _onelake_path(workspace_id, item_id, area, name):
    return f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{item_id}/{area}/{name}"

def bronze_table_path(tbl):
    return _onelake_path(bronze_workspace_id, bronze_item_id, "Tables", tbl)

src_kind = (source_type or "snowflake").strip().lower()
is_sql_source = src_kind in ("azure_sql", "sql_server", "azure_synapse")

def bronze_files_path(tbl):
    return _onelake_path(bronze_workspace_id, bronze_item_id, "Files",
                          f"bronze/{src_kind}/{tbl.lower()}/{run_id}")

def silver_table_path(tbl):
    return _onelake_path(silver_workspace_id, silver_item_id, "Tables", tbl)

def control_table_path(name):
    return _onelake_path(control_workspace_id, control_item_id, "Tables", name)

sf_options_base = {
    "sfUrl": f"{sf_account}.snowflakecomputing.com",
    "sfUser": sf_user,
    "sfPassword": sf_password,
    "sfDatabase": sf_database,
    "sfWarehouse": sf_warehouse,
    "sfRole": sf_role,
}

# Azure SQL / SQL Server / Synapse: the Microsoft SQL Server JDBC driver
# ships with the Fabric Spark runtime, so no custom library is needed.
jdbc_url = (f"jdbc:sqlserver://{sql_host}:{sql_port or '1433'};database={sql_database};"
            "encrypt=true;trustServerCertificate=false;loginTimeout=30")

def read_source(db, sch, tbl, inc_col=None, prev_wm=None):
    '''One source table as a DataFrame, optionally filtered past a watermark.'''
    if is_sql_source:
        q = f"SELECT * FROM [{sch}].[{tbl}]"
        if inc_col and prev_wm is not None:
            q += f" WHERE [{inc_col}] > '{str(prev_wm).replace(chr(39), chr(39) * 2)}'"
        return (spark.read.format("jdbc")
                .option("url", jdbc_url)
                .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
                .option("user", sql_user).option("password", sql_password)
                .option("query", q)
                .option("fetchsize", 10000)
                .load())
    options = dict(sf_options_base)
    q = f'SELECT * FROM "{db or sf_database}"."{sch}"."{tbl}"'
    if inc_col and prev_wm is not None:
        q += f' WHERE "{inc_col}" > \\'{prev_wm}\\''
    options["query"] = q
    return spark.read.format("snowflake").options(**options).load()

job_started_at = datetime.now(timezone.utc).isoformat()
results = []

print(f"Medallion Spark job starting — run_id={run_id}, {len(tables)} table(s), "
      f"load_type={load_type}, build_silver={do_silver}")
"""

_WATERMARK_CELL = """\
# ── Watermark helpers (LH_Control.watermarks, key/value/updated_at) ──
def read_watermark(key):
    path = control_table_path("watermarks")
    try:
        if not DeltaTable.isDeltaTable(spark, path):
            return None
        df = spark.read.format("delta").load(path)
        row = (df.filter(F.col("key") == key)
                 .orderBy(F.col("updated_at").desc())
                 .limit(1).collect())
        return row[0]["value"] if row else None
    except Exception as exc:  # noqa: BLE001
        print(f"read_watermark({key}) failed (treated as no prior watermark): {exc}")
        return None

def write_watermark(key, value):
    path = control_table_path("watermarks")
    row_df = spark.createDataFrame([{
        "key": key, "value": str(value),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }])
    if DeltaTable.isDeltaTable(spark, path):
        dt = DeltaTable.forPath(spark, path)
        (dt.alias("t").merge(row_df.alias("s"), "t.key = s.key")
           .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        row_df.write.format("delta").mode("overwrite").save(path)
"""

_STATUS_WRITE_CELL = """\
# ── LH_Control status writers (job_run / job_run_table) — same schema
#    metadata_service.py uses, so the existing pandas-engine reader code
#    (delta-rs / pyarrow) can read rows written by Spark unmodified. ──
def _upsert_job_run_table_row(row: dict):
    path = control_table_path("job_run_table")
    row_df = spark.createDataFrame([row])
    if DeltaTable.isDeltaTable(spark, path):
        dt = DeltaTable.forPath(spark, path)
        (dt.alias("t").merge(row_df.alias("s"),
                              "t.run_id = s.run_id AND t.source_fqn = s.source_fqn AND t.layer = s.layer")
           .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        row_df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)

def _upsert_job_run_row(row: dict):
    path = control_table_path("job_run")
    row_df = spark.createDataFrame([row])
    if DeltaTable.isDeltaTable(spark, path):
        dt = DeltaTable.forPath(spark, path)
        (dt.alias("t").merge(row_df.alias("s"), "t.run_id = s.run_id")
           .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        row_df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
"""

_MAIN_LOOP_CELL = """\
# The whole loop is wrapped in an outer try/except as a last-resort safety
# net: without it, ANY exception escaping a per-table iteration (e.g. a
# Delta write failing on the very first status-row upsert, before the
# inner per-table try/except even starts) crashes this entire cell
# uncaught, which Fabric reports only as a generic
# "System_Cancelled_Session_Statements_Failed" session cancellation with
# no further detail — and worse, silently leaves `results` incomplete, so
# FINALIZE_CELL's job_run summary would otherwise be wrong (e.g. reporting
# SUCCESS with 0/0 tables). If this outer handler fires, it writes an
# explicit FAILED job_run row itself (so the UI shows a real reason) and
# re-raises so the run is still correctly reported as failed overall.
try:
    for it in tables:
        db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
        fqn = f"{db}.{sch}.{tbl}"
        is_incremental, incremental_column, pk_cols = _table_load_cfg(it)
        tbl_started_at = datetime.now(timezone.utc).isoformat()
        entry = {"source": fqn, "table": tbl, "bronze_status": "pending", "bronze_rows": 0,
                 "silver_status": "skipped", "silver_rows": 0, "message": ""}

        try:
            _upsert_job_run_table_row({
                "run_id": run_id, "client_id": client_id, "source_fqn": fqn, "target_table": tbl,
                "layer": "bronze", "status": "RUNNING", "rows_read": 0, "rows_written": 0,
                "attempts": 1, "started_at": tbl_started_at, "completed_at": "", "duration_sec": 0.0,
                "error_message": "",
            })

            prev_wm = read_watermark(fqn) if is_incremental else None
            df = (read_source(db, sch, tbl, incremental_column if is_incremental else None, prev_wm)
                    .withColumn("_LOADED_AT", F.current_timestamp())
                    .withColumn("_SOURCE_SCHEMA", F.lit(sch))
                    .withColumn("_SOURCE_TABLE", F.lit(tbl))
                    .withColumn("_RUN_ID", F.lit(run_id)))
            df.cache()
            total = df.count()

            # (2) Land immutable raw parquet for this run
            df.write.mode("overwrite").parquet(bronze_files_path(tbl))

            # (3) Bronze Delta write
            if is_incremental and pk_cols and all(k in df.columns for k in pk_cols):
                if DeltaTable.isDeltaTable(spark, bronze_table_path(tbl)):
                    dt = DeltaTable.forPath(spark, bronze_table_path(tbl))
                    predicate = " AND ".join(f"s.{k} = t.{k}" for k in pk_cols)
                    (dt.alias("t").merge(df.alias("s"), predicate)
                       .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
                else:
                    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(bronze_table_path(tbl))
            elif is_incremental:
                df.write.format("delta").mode("append").option("mergeSchema", "true").save(bronze_table_path(tbl))
            else:
                df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(bronze_table_path(tbl))

            if is_incremental and incremental_column in df.columns:
                new_wm_row = df.agg(F.max(F.col(incremental_column)).alias("m")).collect()
                new_wm = new_wm_row[0]["m"] if new_wm_row else None
                if new_wm is not None and str(new_wm) != str(prev_wm):
                    write_watermark(fqn, new_wm)

            entry["bronze_status"] = "success"
            entry["bronze_rows"] = total
            entry["message"] = f"{total:,} rows -> bronze/{tbl} (Fabric Spark)"

            # (4) Silver build — reuses the in-memory Bronze df (no OneLake re-read)
            silver_status, silver_rows = "skipped", 0
            if do_silver:
                business_cols = [c for c in df.columns if not c.startswith("_")]
                sdf = df
                if pk_cols and all(k in df.columns for k in pk_cols):
                    w = Window.partitionBy(*pk_cols).orderBy(F.col("_LOADED_AT").desc())
                    sdf = sdf.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
                else:
                    sdf = sdf.dropDuplicates(business_cols)
                hash_input = F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in business_cols])
                sdf = (sdf.withColumn("_HASH_KEY", F.sha2(hash_input, 256))
                           .withColumn("_SILVER_LOADED_AT", F.current_timestamp()))
                sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_table_path(tbl))
                silver_rows = sdf.count()
                silver_status = "success"
            entry["silver_status"] = silver_status
            entry["silver_rows"] = silver_rows

            df.unpersist()

            _upsert_job_run_table_row({
                "run_id": run_id, "client_id": client_id, "source_fqn": fqn, "target_table": tbl,
                "layer": "bronze", "status": "SUCCESS", "rows_read": total, "rows_written": total,
                "attempts": 1, "started_at": tbl_started_at,
                "completed_at": datetime.now(timezone.utc).isoformat(), "duration_sec": 0.0,
                "error_message": "",
            })
            if do_silver:
                _upsert_job_run_table_row({
                    "run_id": run_id, "client_id": client_id, "source_fqn": fqn, "target_table": tbl,
                    "layer": "silver", "status": "SUCCESS" if silver_status == "success" else "FAILED",
                    "rows_read": silver_rows, "rows_written": silver_rows,
                    "attempts": 1, "started_at": tbl_started_at,
                    "completed_at": datetime.now(timezone.utc).isoformat(), "duration_sec": 0.0,
                    "error_message": "" if silver_status == "success" else "Silver build failed",
                })
        except Exception as exc:  # noqa: BLE001
            entry["bronze_status"] = "failed"
            entry["message"] = str(exc)
            try:
                _upsert_job_run_table_row({
                    "run_id": run_id, "client_id": client_id, "source_fqn": fqn, "target_table": tbl,
                    "layer": "bronze", "status": "FAILED", "rows_read": 0, "rows_written": 0,
                    "attempts": 1, "started_at": tbl_started_at,
                    "completed_at": datetime.now(timezone.utc).isoformat(), "duration_sec": 0.0,
                    "error_message": str(exc)[:2000],
                })
            except Exception as _report_exc:  # noqa: BLE001
                print(f"Also failed to write FAILED status row for {fqn}: {_report_exc}")
            print(f"Table {fqn} FAILED: {exc}")

        results.append(entry)
except Exception as _loop_exc:  # noqa: BLE001
    # Last-resort safety net: something crashed OUTSIDE the per-table
    # try/except above (e.g. the very first status-row upsert failing due
    # to a bad control_workspace_id/control_item_id parameter, or a bug in
    # per-table setup before the inner try starts). Without this, the
    # exception would propagate uncaught, Fabric would cancel the whole
    # session, and the UI would show nothing but a generic
    # "statement execution failure" — no indication of *why*. Record an
    # explicit FAILED job_run row here (best-effort) before re-raising so
    # the run is still correctly reported as failed overall, but now with
    # a real reason visible in the UI.
    print(f"FATAL: pipeline crashed outside per-table handling: {type(_loop_exc).__name__}: {_loop_exc}")
    try:
        _upsert_job_run_row({
            "run_id": run_id, "client_id": client_id, "status": "FAILED", "load_type": load_type,
            "build_silver": do_silver, "engine": "fabric_spark", "total_tables": len(tables),
            "success_count": 0, "failed_count": max(len(tables) - len(results), 0),
            "started_at": job_started_at, "completed_at": datetime.now(timezone.utc).isoformat(),
            "duration_sec": 0.0,
            "message": f"FATAL (pipeline crashed before completing): {type(_loop_exc).__name__}: {_loop_exc}",
        })
    except Exception as _report_exc:  # noqa: BLE001
        print(f"Also failed to write emergency job_run row: {_report_exc}")
    raise
"""

_FINALIZE_CELL = """\
success_count = sum(1 for r in results if r["bronze_status"] == "success")
failed_count = len(results) - success_count
status = "SUCCESS" if failed_count == 0 else ("FAILED" if success_count == 0 else "PARTIAL_FAILED")

_upsert_job_run_row({
    "run_id": run_id, "client_id": client_id, "status": status, "load_type": load_type,
    "build_silver": do_silver, "engine": "fabric_spark", "total_tables": len(results),
    "success_count": success_count, "failed_count": failed_count, "started_at": job_started_at,
    "completed_at": datetime.now(timezone.utc).isoformat(), "duration_sec": 0.0,
    "message": f"{status}: {success_count}/{len(results)} table(s) succeeded (Fabric Spark engine).",
})

print(json.dumps({"run_id": run_id, "status": status, "results": results}, default=str))
"""


def build_notebook() -> dict:
    """Return the full .ipynb JSON (as a dict) for the medallion Spark job."""
    cells = [
        _md_cell(
            "# Migration Studio — Medallion Spark Job\n\n"
            "Auto-generated and kept in sync by the app on every run "
            "(`FabricSparkJobService.ensure_notebook`). Do not edit manually — "
            "changes will be overwritten on the next run trigger.\n\n"
            "Snowflake sources need the **Snowflake Spark connector** "
            "(`net.snowflake.spark.snowflake` + `net.snowflake:snowflake-jdbc`) "
            "as a custom library; Azure SQL / SQL Server use the built-in JDBC driver."
        ),
        _code_cell(_PARAMS_CELL, tags=["parameters"]),
        _code_cell(_SETUP_CELL),
        _code_cell(_WATERMARK_CELL),
        _code_cell(_STATUS_WRITE_CELL),
        _code_cell(_MAIN_LOOP_CELL),
        _code_cell(_FINALIZE_CELL),
    ]
    return {
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {
            "language_info": {"name": "python"},
            "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"},
        },
        "cells": cells,
    }


# ── Fabric-native ".py" percent-script format ──
#
# Fabric's Item Definition API (create / updateDefinition) for Notebook
# items rejects a "notebook-content.ipynb" payload for items whose stored
# definition is already in the ".py" format — which is what a workspace's
# notebook gets converted to once a Spark environment/custom library is
# attached via the Fabric UI (``GET .../getDefinition`` on such an item
# returns a "notebook-content.py" part, not ".ipynb"). Sending .ipynb to
# update one of these fails with a "PyToIPynbFailure ... file suffix type
# .ipynb is not supported" error.
#
# Because that failure was previously only logged as a warning before
# falling back to reusing the existing (increasingly stale) notebook
# as-is, every update attempt since whenever a Spark environment was
# first attached silently no-opped — so newer pipeline features (like
# writing the Silver-layer status row into job_run_table) never actually
# reached the deployed notebook. Building the definition in this native
# ".py" format instead is what actually lands successfully.
_NOTEBOOK_MARKDOWN = (
    "# Migration Studio \u2014 Medallion Spark Job\n"
    "\n"
    "Auto-generated and kept in sync by the app on every run "
    "(`FabricSparkJobService.ensure_notebook`). Do not edit manually \u2014 "
    "changes will be overwritten on the next run trigger.\n"
    "\n"
    "Snowflake sources need the **Snowflake Spark connector** "
    "(`net.snowflake.spark.snowflake` + `net.snowflake:snowflake-jdbc`) "
    "as a custom library; Azure SQL / SQL Server use the built-in JDBC driver."
)

# Bare minimum notebook-level metadata for a BRAND NEW item (no Spark
# environment attached yet — there's nothing to preserve). When updating
# an EXISTING item, the caller should instead pass the real
# kernel_info/dependencies parsed from that item's current definition
# (see ``parse_notebook_metadata`` in fabric_spark_connector.py) so an
# already-attached Spark environment (and its custom libraries, e.g. the
# Snowflake connector) isn't silently detached by this update.
DEFAULT_TOP_METADATA = {"kernel_info": {"name": "synapse_pyspark"}}

_CODE_CELL_META_LINES = (
    "# META {\n"
    "# META   \"language\": \"python\",\n"
    "# META   \"language_group\": \"synapse_pyspark\"\n"
    "# META }"
)


def _meta_lines(obj: dict) -> str:
    body = json.dumps(obj, indent=2)
    return "\n".join(f"# META {line}" if line else "# META" for line in body.splitlines())


def _markdown_lines(text: str) -> str:
    return "\n".join((f"# {line}" if line else "#") for line in text.split("\n"))


def build_notebook_py_source(top_metadata: Optional[dict] = None) -> str:
    """Return the medallion Spark notebook's definition in Fabric's native
    ".py" percent-script format (see module note above for why this,
    rather than raw .ipynb JSON, is what must be sent to the Item
    Definition API).

    ``top_metadata`` is the notebook-level metadata dict (kernel_info +
    optionally dependencies.environment) — pass the value parsed from an
    existing item's current definition to preserve an attached Spark
    environment across updates; omit (or pass ``None``) only for a
    brand-new item.
    """
    meta = top_metadata or DEFAULT_TOP_METADATA
    parts = [
        "# Fabric notebook source",
        "",
        "# METADATA ********************",
        "",
        _meta_lines(meta),
        "",
        "# MARKDOWN ********************",
        "",
        _markdown_lines(_NOTEBOOK_MARKDOWN),
        "",
        "# PARAMETERS CELL ********************",
        "",
        _PARAMS_CELL.rstrip("\n"),
        "",
        "",
    ]
    for code in (_SETUP_CELL, _WATERMARK_CELL, _STATUS_WRITE_CELL, _MAIN_LOOP_CELL, _FINALIZE_CELL):
        parts.extend([
            "# METADATA ********************",
            "",
            _CODE_CELL_META_LINES,
            "",
            "# CELL ********************",
            "",
            code.rstrip("\n"),
            "",
            "",
        ])
    return "\n".join(parts).rstrip("\n") + "\n"
