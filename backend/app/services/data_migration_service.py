"""Data Migration Service – HIGH-PERFORMANCE parallel, bulk-load engine.

Uses Snowflake write_pandas (PUT + COPY INTO) for 10-50x faster ingestion
compared to executemany.  Tables migrate in parallel via ThreadPoolExecutor.
Handles 1M-10M+ rows per table in minutes.
"""

from __future__ import annotations

import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Optional, List

import pandas as pd
from sqlalchemy import text
from snowflake.connector.pandas_tools import write_pandas

from app.models.data_migration_model import (
    JobProgress,
    JobStatus,
    LayerStatus,
    MigrationRun,
    RunStatus,
    RunProgressResponse,
)
from app.services.client_service import ClientService
from app.services import keyvault_service
from app.engine.source_connector import get_source_connection
from app.engine.snowflake_connector import get_snowflake_connection
from app.engine.spark_engine import is_spark_available, SparkMigrationEngine

logger = logging.getLogger(__name__)
_client_svc = ClientService()

_runs: dict[str, MigrationRun] = {}

# ── Performance tuning constants ─────────────────────────────
CHUNK_SIZE = 100_000       # rows per DataFrame chunk from source
MAX_PARALLEL_TABLES = 4    # concurrent table migrations
META_DB = "METACONFIGDB"
META_SCHEMA = "MIGRATION_METADATA"
META_TABLE = "MIGRATION_METADATA"
WATERMARK_TABLE = "INCREMENTAL_WATERMARK"


class DataMigrationService:
    """Orchestrates metadata-driven data movement: Source SQL → RAW → BRONZE → SILVER."""

    # ── Load jobs from saved metadata config ─────────────────
    def get_jobs(self, client_id: str) -> List[JobProgress]:
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return []
        mc = client.snowflake_env.metadata_config
        if not mc or not mc.enabled:
            return []

        jobs: List[JobProgress] = []
        for i, tj in enumerate(mc.table_jobs):
            raw_s = tj.raw_schema or "RAW"
            bronze_s = tj.bronze_schema or "BRONZE"
            silver_s = tj.silver_schema or "SILVER"
            tgt_table = tj.source_table.upper()
            load = tj.load_type.value if hasattr(tj.load_type, "value") else tj.load_type
            engine = tj.engine.value if hasattr(tj.engine, "value") else (tj.engine or "pandas")

            jobs.append(JobProgress(
                job_id=f"job_{i}_{tj.source_schema}_{tj.source_table}".lower(),
                source_schema=tj.source_schema,
                source_table=tj.source_table,
                target_table=tgt_table,
                raw_schema=raw_s,
                bronze_schema=bronze_s,
                silver_schema=silver_s,
                load_type=load,
                incremental_column=tj.incremental_column.upper() if tj.incremental_column else None,
                primary_key=tj.primary_key.upper() if tj.primary_key else None,
                pii_columns=[c.upper() for c in (tj.pii_columns or [])],
                engine=engine,
                status=JobStatus.PENDING,
                enabled=tj.enabled,
                layers=[
                    LayerStatus(layer="RAW", schema_name=raw_s),
                    LayerStatus(layer="BRONZE", schema_name=bronze_s),
                    LayerStatus(layer="SILVER", schema_name=silver_s),
                ],
            ))
        return jobs

    # ── Start a migration run ────────────────────────────────
    def start_run(self, client_id: str, job_ids: Optional[List[str]] = None) -> MigrationRun:
        jobs = self.get_jobs(client_id)
        if not jobs:
            raise ValueError("No metadata-driven jobs found. Enable metadata mode in Settings and add table jobs.")

        if job_ids:
            id_set = set(job_ids)
            # Match by job_id OR by schema.table identifier
            jobs = [j for j in jobs
                    if j.job_id in id_set
                    or f"{j.source_schema}.{j.source_table}" in id_set]
        jobs = [j for j in jobs if j.enabled]
        if not jobs:
            raise ValueError("No enabled jobs to run.")

        run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        run = MigrationRun(
            run_id=run_id,
            client_id=client_id,
            status=RunStatus.RUNNING,
            jobs=jobs,
            started_at=datetime.now(timezone.utc),
        )
        _runs[run_id] = run

        thread = threading.Thread(target=self._execute_run, args=(client_id, run_id), daemon=True)
        thread.start()
        return run

    # ── Progress ─────────────────────────────────────────────
    def get_progress(self, run_id: str) -> Optional[RunProgressResponse]:
        run = _runs.get(run_id)
        if not run:
            return None
        now = datetime.now(timezone.utc)
        elapsed = (now - run.started_at).total_seconds() if run.started_at else 0
        return RunProgressResponse(
            run_id=run.run_id,
            status=run.status,
            jobs=run.jobs,
            total_jobs=len(run.jobs),
            completed_jobs=sum(1 for j in run.jobs if j.status == JobStatus.COMPLETED),
            failed_jobs=sum(1 for j in run.jobs if j.status == JobStatus.FAILED),
            running_jobs=sum(1 for j in run.jobs if j.status == JobStatus.RUNNING),
            total_rows=sum(j.rows_total for j in run.jobs),
            migrated_rows=sum(j.rows_migrated for j in run.jobs),
            elapsed_seconds=round(elapsed, 1),
        )

    # ── Cancel ───────────────────────────────────────────────
    def cancel_run(self, run_id: str) -> dict:
        run = _runs.get(run_id)
        if not run:
            return {"status": "not_found"}
        run.status = RunStatus.CANCELLED
        for j in run.jobs:
            if j.status in (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING):
                j.status = JobStatus.CANCELLED
                for ly in j.layers:
                    if ly.status in (JobStatus.PENDING, JobStatus.RUNNING):
                        ly.status = JobStatus.CANCELLED
        return {"status": "cancelled", "run_id": run_id}

    # ── List recent runs ─────────────────────────────────────
    def list_runs(self, client_id: str) -> List[MigrationRun]:
        return [r for r in _runs.values() if r.client_id == client_id]

    # ── Watermark viewer ─────────────────────────────────────
    def get_watermarks(self, client_id: str) -> list:
        """Fetch all rows from INCREMENTAL_WATERMARK table."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return []
        conn = None
        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            cur.execute(
                f"SELECT SOURCE_SCHEMA, SOURCE_TABLE, INCREMENTAL_COLUMN, "
                f"WATERMARK_VALUE, WATERMARK_TYPE, ROWS_LOADED, RUN_ID, "
                f"UPDATED_AT, CREATED_AT "
                f"FROM {META_DB}.{META_SCHEMA}.{WATERMARK_TABLE} "
                f"ORDER BY UPDATED_AT DESC"
            )
            rows = cur.fetchall()
            cols = ["source_schema", "source_table", "incremental_column",
                    "watermark_value", "watermark_type", "rows_loaded", "run_id",
                    "updated_at", "created_at"]
            return [dict(zip(cols, [str(v) if v is not None else None for v in r])) for r in rows]
        except Exception as exc:
            logger.warning("Could not read watermarks: %s", exc)
            return []
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    # ══════════════════════════════════════════════════════════
    # Background execution — PARALLEL table migrations
    # ══════════════════════════════════════════════════════════
    def _execute_run(self, client_id: str, run_id: str):
        run = _runs.get(run_id)
        if not run:
            return

        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.sources:
            run.status = RunStatus.PARTIALLY_FAILED
            for j in run.jobs:
                j.status = JobStatus.FAILED
                j.error_message = "Client, Snowflake, or Source not configured"
            return

        sf_config = client.snowflake_env
        # Match the source configured for this client's active path (client.sources can
        # accumulate stale entries from other source types after switching migration paths).
        src_entry = next(
            (s for s in client.sources if s.connection.source_type == client.source_type),
            client.sources[0],
        )
        src_cfg = src_entry.connection
        target_db = sf_config.databases[0] if sf_config.databases else "MIGRATION_DB"

        try:
            src_engine = get_source_connection(src_cfg)
        except Exception as exc:
            logger.exception("Source connection failed")
            run.status = RunStatus.PARTIALLY_FAILED
            for j in run.jobs:
                j.status = JobStatus.FAILED
                j.error_message = f"Source connection failed: {exc}"
            return

        # ── Create METACONFIGDB and MIGRATION_METADATA table ──
        try:
            meta_conn = get_snowflake_connection(sf_config)
            self._ensure_meta_db(meta_conn)
            meta_conn.close()
        except Exception as exc:
            logger.warning("Could not create metadata DB/table: %s", exc)

        # ── Parallel table migration ─────────────────────────
        workers = min(MAX_PARALLEL_TABLES, len(run.jobs))
        logger.info("Starting parallel migration: %d tables, %d workers", len(run.jobs), workers)

        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="mig") as pool:
            futures = {}
            for job in run.jobs:
                if run.status == RunStatus.CANCELLED:
                    break
                if job.status == JobStatus.CANCELLED:
                    continue
                future = pool.submit(
                    self._execute_job, job, src_engine, sf_config, target_db, run, src_cfg
                )
                futures[future] = job

            for future in as_completed(futures):
                job = futures[future]
                try:
                    future.result()
                except Exception as exc:
                    logger.exception("Parallel job %s failed", job.job_id)
                    if job.status != JobStatus.FAILED:
                        job.status = JobStatus.FAILED
                        job.error_message = str(exc)[:500]

        any_failed = any(j.status == JobStatus.FAILED for j in run.jobs)
        if run.status != RunStatus.CANCELLED:
            run.status = RunStatus.PARTIALLY_FAILED if any_failed else RunStatus.COMPLETED
        run.completed_at = datetime.now(timezone.utc)

        # Auto-persist this run to Snowflake VALIDATION_PLANS so it survives container restarts
        try:
            from app.services.validation_service import ValidationService
            ValidationService().sync_plans_to_snowflake(client_id)
            logger.info("Auto-synced migration run %s to Snowflake VALIDATION_PLANS", run_id)
        except Exception as exc:
            logger.warning("Auto-sync to VALIDATION_PLANS failed: %s", exc)

    # ──────────────────────────────────────────────────────────
    # Single job: Source → RAW → BRONZE → SILVER
    # Uses write_pandas (PUT + COPY INTO) for bulk performance
    # ──────────────────────────────────────────────────────────
    def _execute_job(self, job: JobProgress, src_engine, sf_config, target_db: str, run: MigrationRun, src_cfg=None):
        job.status = JobStatus.RUNNING
        job.started_at = datetime.now(timezone.utc)

        # Log metadata: job started
        self._log_meta(sf_config, run.run_id, job, target_db, "RUNNING", "Job started")

        # Ensure we have 3 layer entries
        layer_map = {ly.layer: ly for ly in job.layers}
        raw_ly = layer_map.get("RAW")
        bronze_ly = layer_map.get("BRONZE")
        silver_ly = layer_map.get("SILVER")

        is_incremental = job.load_type == "incremental" and job.incremental_column
        inc_col = job.incremental_column  # already uppercased in get_jobs
        pk_col = job.primary_key          # already uppercased in get_jobs

        sf_conn = None
        try:
            # ── Connect to Snowflake ─────────────────────────
            sf_conn = get_snowflake_connection(sf_config)
            sf_cur = sf_conn.cursor()
            sf_cur.execute(f"USE DATABASE {target_db}")

            # ── Read last watermark for incremental ──────────
            last_watermark = None
            if is_incremental:
                last_watermark = self._get_watermark(sf_cur, job.source_schema, job.source_table, inc_col)
                if last_watermark is not None:
                    logger.info("Incremental %s: watermark %s = %s", job.target_table, inc_col, last_watermark)
                else:
                    logger.info("Incremental %s: no prior watermark — first full load", job.target_table)

            # ── Count source rows (total + incremental) ──────
            with src_engine.connect() as conn:
                if is_incremental and last_watermark is not None:
                    count_q = text(
                        f"SELECT COUNT(*) FROM [{job.source_schema}].[{job.source_table}] "
                        f"WHERE [{inc_col}] > :wm"
                    )
                    job.rows_total = conn.execute(count_q, {"wm": last_watermark}).scalar() or 0
                else:
                    count_q = text(f"SELECT COUNT(*) FROM [{job.source_schema}].[{job.source_table}]")
                    job.rows_total = conn.execute(count_q).scalar() or 0

            if job.rows_total == 0:
                job.status = JobStatus.COMPLETED
                job.completed_at = datetime.now(timezone.utc)
                for ly in job.layers:
                    ly.status = JobStatus.COMPLETED
                    ly.rows = 0
                self._log_meta(sf_config, run.run_id, job, target_db, "COMPLETED",
                               "No new rows to process")
                return

            # ── Get source columns for DDL ───────────────────
            with src_engine.connect() as conn:
                col_q = text(
                    "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE "
                    "FROM INFORMATION_SCHEMA.COLUMNS "
                    "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table "
                    "ORDER BY ORDINAL_POSITION"
                )
                columns = conn.execute(col_q, {"schema": job.source_schema, "table": job.source_table}).fetchall()

            col_defs = []
            col_names = []
            for col_name, data_type, max_len, nullable in columns:
                sf_type = self._map_type(data_type, max_len)
                null_str = "" if nullable == "YES" else " NOT NULL"
                col_defs.append(f'"{col_name.upper()}" {sf_type}{null_str}')
                col_names.append(col_name)

            ddl_cols = ", ".join(col_defs)
            quoted_cols = ", ".join([f'"{c.upper()}"' for c in col_names])
            tbl = job.target_table
            upper_cols = [c.upper() for c in col_names]

            # Build PII column set for masking
            pii_set = set(job.pii_columns) if job.pii_columns else set()

            # Determine engine: spark or pandas (default)
            use_spark = (
                job.engine == "spark"
                and is_spark_available()
                and src_cfg is not None
            )
            if job.engine == "spark" and not is_spark_available():
                logger.warning("Spark requested for %s but PySpark/Java not available — falling back to pandas", tbl)

            # ═════════════════════════════════════════════════
            # LAYER 1 — RAW  (Source → Snowflake)
            # ═════════════════════════════════════════════════
            if raw_ly:
                raw_ly.status = JobStatus.RUNNING
                raw_ly.started_at = datetime.now(timezone.utc)

            # Build the source SELECT with incremental WHERE
            if is_incremental and last_watermark is not None:
                where_clause = f" WHERE [{inc_col}] > '{last_watermark}'"
            else:
                where_clause = ""

            new_max_watermark = None  # will track max value of incremental column

            try:
                if use_spark:
                    # ── Spark engine ──
                    logger.info("RAW %s: using Spark engine", tbl)
                    try:
                        spark_eng = SparkMigrationEngine()
                        try:
                            sf_wh = sf_config.warehouses[0].name if sf_config.warehouses else "COMPUTE_WH"

                            def _spark_progress(total, done, stage):
                                job.rows_total = total
                                job.rows_migrated = done

                            # For incremental, Spark needs the watermark
                            spark_load_type = "full" if not is_incremental or last_watermark is None else "append"

                            rows_done = spark_eng.migrate_table_to_raw(
                                src_host=src_cfg.host,
                                src_port=src_cfg.port,
                                src_database=src_cfg.database,
                                src_username=src_cfg.username,
                                src_password=keyvault_service.resolve_source_password(
                                    src_cfg.client_id, src_cfg.source_type.value, src_cfg.password),
                                src_schema=job.source_schema,
                                src_table=job.source_table,
                                sf_account=sf_config.account,
                                sf_user=sf_config.user,
                                sf_password=keyvault_service.resolve_snowflake_destination_password(
                                    sf_config.client_id, sf_config.password),
                                sf_database=target_db,
                                sf_warehouse=sf_wh,
                                sf_role=sf_config.role,
                                sf_schema=job.raw_schema,
                                target_table=tbl,
                                pii_columns=pii_set if pii_set else None,
                                load_type=spark_load_type,
                                incremental_column=inc_col if is_incremental else None,
                                watermark_value=str(last_watermark) if (is_incremental and last_watermark is not None) else None,
                                progress_callback=_spark_progress,
                            )
                            job.rows_total = rows_done
                            job.rows_migrated = rows_done
                        finally:
                            spark_eng.stop()

                        # Get new watermark from Snowflake RAW table
                        if is_incremental and inc_col:
                            sf_cur.execute(f'USE SCHEMA {job.raw_schema}')
                            wm_row = sf_cur.execute(
                                f'SELECT MAX("{inc_col}") FROM "{tbl}"'
                            ).fetchone()
                            if wm_row and wm_row[0] is not None:
                                new_max_watermark = wm_row[0]

                        if raw_ly:
                            raw_ly.status = JobStatus.COMPLETED
                            raw_ly.rows = rows_done
                            raw_ly.completed_at = datetime.now(timezone.utc)
                        logger.info("RAW layer done (Spark) for %s: %d rows", tbl, rows_done)
                    except Exception as spark_exc:
                        logger.warning(
                            "Spark engine failed for %s (%s) — falling back to pandas",
                            tbl, spark_exc,
                        )
                        use_spark = False  # fall through to pandas below

                if not use_spark:
                    # ── Pandas engine ──
                    sf_cur.execute(f"USE SCHEMA {job.raw_schema}")
                    sf_cur.execute(f'CREATE TABLE IF NOT EXISTS "{tbl}" ({ddl_cols})')

                    if not is_incremental or last_watermark is None:
                        # Full load or first incremental: truncate
                        sf_cur.execute(f'TRUNCATE TABLE IF EXISTS "{tbl}"')

                    select_sql = (
                        f"SELECT [{'], ['.join(col_names)}] "
                        f"FROM [{job.source_schema}].[{job.source_table}]"
                        f"{where_clause}"
                    )
                    rows_done = 0
                    chunk_num = 0

                    for chunk_df in pd.read_sql(select_sql, src_engine, chunksize=CHUNK_SIZE):
                        if run.status == RunStatus.CANCELLED:
                            job.status = JobStatus.CANCELLED
                            if raw_ly:
                                raw_ly.status = JobStatus.CANCELLED
                            return

                        chunk_num += 1
                        chunk_df.columns = upper_cols

                        # Track max watermark value from this chunk
                        if is_incremental and inc_col and inc_col in chunk_df.columns:
                            chunk_max = chunk_df[inc_col].max()
                            if chunk_max is not None and (new_max_watermark is None or chunk_max > new_max_watermark):
                                new_max_watermark = chunk_max

                        for pii_col in pii_set:
                            if pii_col in chunk_df.columns:
                                chunk_df[pii_col] = chunk_df[pii_col].where(
                                    chunk_df[pii_col].isna(), "xxxxxxxxxxxx"
                                )

                        write_pandas(
                            conn=sf_conn,
                            df=chunk_df,
                            table_name=tbl,
                            schema=job.raw_schema,
                            database=target_db,
                            chunk_size=CHUNK_SIZE,
                            compression="gzip",
                            on_error="continue",
                        )

                        rows_done += len(chunk_df)
                        job.rows_migrated = rows_done
                        logger.info(
                            "RAW %s chunk %d: %d rows (total %d / %d)",
                            tbl, chunk_num, len(chunk_df), rows_done, job.rows_total,
                        )

                    if raw_ly:
                        raw_ly.status = JobStatus.COMPLETED
                        raw_ly.rows = rows_done
                        raw_ly.completed_at = datetime.now(timezone.utc)
                    logger.info("RAW layer done (pandas) for %s: %d rows in %d chunks", tbl, rows_done, chunk_num)

            except Exception as exc:
                logger.exception("RAW layer failed for %s", tbl)
                if raw_ly:
                    raw_ly.status = JobStatus.FAILED
                    raw_ly.error_message = str(exc)[:500]
                raise  # propagate to job-level handler

            if run.status == RunStatus.CANCELLED:
                return

            # ═════════════════════════════════════════════════
            # LAYER 2 — BRONZE  (from RAW with audit columns)
            # ═════════════════════════════════════════════════
            if bronze_ly:
                bronze_ly.status = JobStatus.RUNNING
                bronze_ly.started_at = datetime.now(timezone.utc)
            try:
                sf_cur.execute(f"USE SCHEMA {job.bronze_schema}")
                bronze_extra = (
                    f', CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "_LOADED_AT"'
                    f", '{job.source_schema}' AS \"_SOURCE_SCHEMA\""
                    f", '{job.source_table}' AS \"_SOURCE_TABLE\""
                )

                if is_incremental and last_watermark is not None and pk_col:
                    # ── Incremental MERGE into BRONZE ────────
                    # Ensure bronze table exists first
                    sf_cur.execute(
                        f'CREATE TABLE IF NOT EXISTS "{tbl}" AS '
                        f'SELECT {quoted_cols}{bronze_extra} '
                        f'FROM {target_db}.{job.raw_schema}."{tbl}" WHERE 1=0'
                    )
                    # Build MERGE: match on PK, update all non-PK cols, insert new rows
                    update_set = ", ".join(
                        f'tgt."{c.upper()}" = src."{c.upper()}"'
                        for c in col_names if c.upper() != pk_col
                    )
                    update_set += ', tgt."_LOADED_AT" = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ'
                    insert_cols = f'{quoted_cols}, "_LOADED_AT", "_SOURCE_SCHEMA", "_SOURCE_TABLE"'
                    insert_vals = ", ".join([f'src."{c.upper()}"' for c in col_names])
                    insert_vals += (
                        f", CURRENT_TIMESTAMP()::TIMESTAMP_NTZ"
                        f", '{job.source_schema}'"
                        f", '{job.source_table}'"
                    )
                    merge_sql = (
                        f'MERGE INTO {target_db}.{job.bronze_schema}."{tbl}" tgt '
                        f'USING (SELECT {quoted_cols} FROM {target_db}.{job.raw_schema}."{tbl}" '
                        f'       WHERE "{inc_col}" > \'{last_watermark}\') src '
                        f'ON tgt."{pk_col}" = src."{pk_col}" '
                        f'WHEN MATCHED THEN UPDATE SET {update_set} '
                        f'WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})'
                    )
                    sf_cur.execute(merge_sql)
                    logger.info("BRONZE MERGE for %s completed", tbl)
                else:
                    # ── Full load: DROP + CTAS ───────────────
                    sf_cur.execute(f'DROP TABLE IF EXISTS "{tbl}"')
                    ctas = (
                        f'CREATE TABLE "{tbl}" AS '
                        f'SELECT {quoted_cols}{bronze_extra} '
                        f'FROM {target_db}.{job.raw_schema}."{tbl}"'
                    )
                    sf_cur.execute(ctas)

                cnt = sf_cur.execute(f'SELECT COUNT(*) FROM "{tbl}"').fetchone()[0]
                if bronze_ly:
                    bronze_ly.status = JobStatus.COMPLETED
                    bronze_ly.rows = cnt
                    bronze_ly.completed_at = datetime.now(timezone.utc)
                logger.info("BRONZE layer done for %s: %d rows", tbl, cnt)

            except Exception as exc:
                logger.exception("BRONZE layer failed for %s", tbl)
                if bronze_ly:
                    bronze_ly.status = JobStatus.FAILED
                    bronze_ly.error_message = str(exc)[:500]
                raise

            if run.status == RunStatus.CANCELLED:
                return

            # ═════════════════════════════════════════════════
            # LAYER 3 — SILVER  (from BRONZE with _HASH_KEY)
            # ═════════════════════════════════════════════════
            if silver_ly:
                silver_ly.status = JobStatus.RUNNING
                silver_ly.started_at = datetime.now(timezone.utc)
            try:
                sf_cur.execute(f"USE SCHEMA {job.silver_schema}")
                silver_hash = f", MD5(CONCAT_WS('|', {quoted_cols})) AS \"_HASH_KEY\""

                if is_incremental and last_watermark is not None and pk_col:
                    # ── Incremental MERGE into SILVER ────────
                    sf_cur.execute(
                        f'CREATE TABLE IF NOT EXISTS "{tbl}" AS '
                        f'SELECT *{silver_hash} '
                        f'FROM {target_db}.{job.bronze_schema}."{tbl}" WHERE 1=0'
                    )
                    # Build silver cols from bronze (includes _LOADED_AT, _SOURCE_SCHEMA, _SOURCE_TABLE)
                    bronze_star_cols = sf_cur.execute(
                        f'SELECT COLUMN_NAME FROM {target_db}.INFORMATION_SCHEMA.COLUMNS '
                        f'WHERE TABLE_SCHEMA = \'{job.bronze_schema}\' AND TABLE_NAME = \'{tbl}\' '
                        f'ORDER BY ORDINAL_POSITION'
                    ).fetchall()
                    bronze_col_list = [r[0] for r in bronze_star_cols]
                    bronze_quoted = ", ".join([f'src."{c}"' for c in bronze_col_list])
                    # Update set for silver: all bronze cols except PK + recalculate _HASH_KEY
                    s_update = ", ".join(
                        f'tgt."{c}" = src."{c}"'
                        for c in bronze_col_list if c != pk_col
                    )
                    src_hash_cols = ", ".join([f'src."{c.upper()}"' for c in col_names])
                    s_update += f", tgt.\"_HASH_KEY\" = MD5(CONCAT_WS('|', {src_hash_cols}))"
                    s_insert_cols = ", ".join([f'"{c}"' for c in bronze_col_list]) + ', "_HASH_KEY"'
                    s_insert_vals = bronze_quoted + f", MD5(CONCAT_WS('|', {src_hash_cols}))"
                    merge_sql = (
                        f'MERGE INTO {target_db}.{job.silver_schema}."{tbl}" tgt '
                        f'USING (SELECT * FROM {target_db}.{job.bronze_schema}."{tbl}" '
                        f'       WHERE "{inc_col}" > \'{last_watermark}\') src '
                        f'ON tgt."{pk_col}" = src."{pk_col}" '
                        f'WHEN MATCHED THEN UPDATE SET {s_update} '
                        f'WHEN NOT MATCHED THEN INSERT ({s_insert_cols}) VALUES ({s_insert_vals})'
                    )
                    sf_cur.execute(merge_sql)
                    logger.info("SILVER MERGE for %s completed", tbl)
                else:
                    # ── Full load: DROP + CTAS ───────────────
                    sf_cur.execute(f'DROP TABLE IF EXISTS "{tbl}"')
                    ctas = (
                        f'CREATE TABLE "{tbl}" AS '
                        f'SELECT *{silver_hash} '
                        f'FROM {target_db}.{job.bronze_schema}."{tbl}"'
                    )
                    sf_cur.execute(ctas)

                cnt = sf_cur.execute(f'SELECT COUNT(*) FROM "{tbl}"').fetchone()[0]
                if silver_ly:
                    silver_ly.status = JobStatus.COMPLETED
                    silver_ly.rows = cnt
                    silver_ly.completed_at = datetime.now(timezone.utc)
                logger.info("SILVER layer done for %s: %d rows", tbl, cnt)

            except Exception as exc:
                logger.exception("SILVER layer failed for %s", tbl)
                if silver_ly:
                    silver_ly.status = JobStatus.FAILED
                    silver_ly.error_message = str(exc)[:500]
                raise

            # ── Save watermark after ALL layers succeed ──────
            if is_incremental and new_max_watermark is not None:
                self._save_watermark(
                    sf_cur, job.source_schema, job.source_table,
                    inc_col, str(new_max_watermark), run.run_id,
                    job.rows_migrated,
                )
                logger.info("Watermark saved for %s.%s: %s = %s",
                            job.source_schema, job.source_table, inc_col, new_max_watermark)

            # ── Job complete ─────────────────────────────────
            job.status = JobStatus.COMPLETED
            job.completed_at = datetime.now(timezone.utc)
            job.elapsed_seconds = round((job.completed_at - job.started_at).total_seconds(), 1)
            logger.info("Job %s completed: %d rows across 3 layers in %.1fs",
                        job.job_id, job.rows_migrated, job.elapsed_seconds)
            self._log_meta(sf_config, run.run_id, job, target_db, "COMPLETED",
                           f"{job.rows_migrated} rows, {job.elapsed_seconds}s")

        except Exception as exc:
            logger.exception("Job %s failed", job.job_id)
            job.status = JobStatus.FAILED
            job.error_message = str(exc)[:500]
            job.completed_at = datetime.now(timezone.utc)
            if job.started_at:
                job.elapsed_seconds = round((job.completed_at - job.started_at).total_seconds(), 1)
            self._log_meta(sf_config, run.run_id, job, target_db, "FAILED", str(exc)[:300])
        finally:
            if sf_conn:
                try:
                    sf_conn.close()
                except Exception:
                    pass

    @staticmethod
    def _map_type(sql_type: str, max_len) -> str:
        """Map common SQL Server types to Snowflake types."""
        t = sql_type.lower()
        mapping = {
            "int": "NUMBER(38,0)", "bigint": "NUMBER(38,0)", "smallint": "NUMBER(38,0)",
            "tinyint": "NUMBER(38,0)", "bit": "BOOLEAN",
            "decimal": "NUMBER(38,10)", "numeric": "NUMBER(38,10)",
            "float": "FLOAT", "real": "FLOAT",
            "money": "NUMBER(19,4)", "smallmoney": "NUMBER(10,4)",
            "date": "DATE", "datetime": "TIMESTAMP_NTZ", "datetime2": "TIMESTAMP_NTZ",
            "smalldatetime": "TIMESTAMP_NTZ", "datetimeoffset": "TIMESTAMP_TZ",
            "time": "TIME",
            "uniqueidentifier": "VARCHAR(36)",
            "xml": "VARIANT", "sql_variant": "VARIANT",
            "image": "BINARY", "varbinary": "BINARY",
            "text": "VARCHAR(16777216)", "ntext": "VARCHAR(16777216)",
        }
        if t in mapping:
            return mapping[t]
        if t in ("varchar", "nvarchar", "char", "nchar"):
            if max_len and max_len > 0:
                return f"VARCHAR({min(max_len, 16777216)})"
            return "VARCHAR(16777216)"
        return "VARCHAR(16777216)"

    # ------------------------------------------------------------------ #
    #  METACONFIGDB helpers                                                #
    # ------------------------------------------------------------------ #
    def _ensure_meta_db(self, conn) -> None:
        """Create METACONFIGDB, PUBLIC schema, and MIGRATION_METADATA table
        if they don't already exist."""
        cur = conn.cursor()
        try:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {META_DB}")
            cur.execute(f"USE DATABASE {META_DB}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {META_DB}.{META_SCHEMA}")
            cur.execute(f"USE SCHEMA {META_DB}.{META_SCHEMA}")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {META_DB}.{META_SCHEMA}.{META_TABLE} (
                    ID              NUMBER AUTOINCREMENT PRIMARY KEY,
                    RUN_ID          VARCHAR(64)   NOT NULL,
                    JOB_ID          VARCHAR(128),
                    SOURCE_SCHEMA   VARCHAR(256),
                    SOURCE_TABLE    VARCHAR(256),
                    TARGET_DB       VARCHAR(256),
                    TARGET_TABLE    VARCHAR(256),
                    LAYER           VARCHAR(32),
                    STATUS          VARCHAR(32)   NOT NULL,
                    ROW_COUNT       NUMBER(38,0),
                    STARTED_AT      TIMESTAMP_NTZ,
                    COMPLETED_AT    TIMESTAMP_NTZ,
                    MESSAGE         VARCHAR(4000),
                    CREATED_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            # ── Incremental watermark tracking table ─────────
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {META_DB}.{META_SCHEMA}.{WATERMARK_TABLE} (
                    ID                  NUMBER AUTOINCREMENT PRIMARY KEY,
                    SOURCE_SCHEMA       VARCHAR(256)  NOT NULL,
                    SOURCE_TABLE        VARCHAR(256)  NOT NULL,
                    INCREMENTAL_COLUMN  VARCHAR(256)  NOT NULL,
                    WATERMARK_VALUE     VARCHAR(512)  NOT NULL,
                    WATERMARK_TYPE      VARCHAR(64)   DEFAULT 'AUTO',
                    ROWS_LOADED         NUMBER(38,0)  DEFAULT 0,
                    RUN_ID              VARCHAR(64),
                    UPDATED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    CREATED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            logger.info("METACONFIGDB.%s tables ensured (metadata + watermark).", META_SCHEMA)
        finally:
            cur.close()

    def _get_watermark(self, sf_cur, source_schema: str, source_table: str, inc_col: str):
        """Read the last saved watermark value for a table+column from INCREMENTAL_WATERMARK."""
        try:
            sf_cur.execute(
                f"SELECT WATERMARK_VALUE FROM {META_DB}.{META_SCHEMA}.{WATERMARK_TABLE} "
                f"WHERE SOURCE_SCHEMA = %s AND SOURCE_TABLE = %s AND INCREMENTAL_COLUMN = %s "
                f"ORDER BY UPDATED_AT DESC LIMIT 1",
                (source_schema, source_table, inc_col),
            )
            row = sf_cur.fetchone()
            return row[0] if row else None
        except Exception as exc:
            logger.warning("Could not read watermark for %s.%s: %s", source_schema, source_table, exc)
            return None

    def _save_watermark(self, sf_cur, source_schema: str, source_table: str,
                        inc_col: str, watermark_value: str, run_id: str, rows_loaded: int):
        """Upsert the watermark value into INCREMENTAL_WATERMARK via MERGE."""
        try:
            sf_cur.execute(f"""
                MERGE INTO {META_DB}.{META_SCHEMA}.{WATERMARK_TABLE} tgt
                USING (SELECT %s AS SOURCE_SCHEMA, %s AS SOURCE_TABLE, %s AS INCREMENTAL_COLUMN) src
                ON  tgt.SOURCE_SCHEMA = src.SOURCE_SCHEMA
                AND tgt.SOURCE_TABLE  = src.SOURCE_TABLE
                AND tgt.INCREMENTAL_COLUMN = src.INCREMENTAL_COLUMN
                WHEN MATCHED THEN UPDATE SET
                    WATERMARK_VALUE = %s,
                    ROWS_LOADED     = %s,
                    RUN_ID          = %s,
                    UPDATED_AT      = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT
                    (SOURCE_SCHEMA, SOURCE_TABLE, INCREMENTAL_COLUMN, WATERMARK_VALUE,
                     ROWS_LOADED, RUN_ID, UPDATED_AT, CREATED_AT)
                VALUES (%s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP())
            """, (
                source_schema, source_table, inc_col,
                watermark_value, rows_loaded, run_id,
                source_schema, source_table, inc_col, watermark_value, rows_loaded, run_id,
            ))
            logger.info("Watermark saved: %s.%s.%s = %s (rows=%d, run=%s)",
                        source_schema, source_table, inc_col, watermark_value, rows_loaded, run_id)
        except Exception as exc:
            logger.error("Failed to save watermark for %s.%s: %s", source_schema, source_table, exc)

    def _log_meta(self, sf_config, run_id: str, job, target_db: str, status: str, message: str = "") -> None:
        """Insert one row into METACONFIGDB.PUBLIC.MIGRATION_METADATA."""
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()
            cur.execute(f"""
                INSERT INTO {META_DB}.{META_SCHEMA}.{META_TABLE}
                    (RUN_ID, JOB_ID, SOURCE_SCHEMA, SOURCE_TABLE,
                     TARGET_DB, TARGET_TABLE, LAYER, STATUS,
                     ROW_COUNT, STARTED_AT, COMPLETED_AT, MESSAGE)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                run_id,
                job.job_id,
                job.source_schema,
                job.source_table,
                target_db or "",
                job.target_table or "",
                next((l.layer for l in reversed(job.layers) if l.status != JobStatus.PENDING), ""),
                status,
                job.rows_migrated or 0,
                job.started_at.isoformat() if job.started_at else None,
                job.completed_at.isoformat() if job.completed_at else None,
                (message or "")[:4000],
            ))
            cur.close()
            logger.debug("Meta logged: run=%s job=%s status=%s", run_id, job.job_id, status)
        except Exception:
            logger.warning("Failed to log metadata for job %s", job.job_id, exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
