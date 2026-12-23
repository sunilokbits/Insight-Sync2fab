"""Snowflake → Fabric data migration service.

For the snowflake_to_fabric path this reads selected Snowflake tables and
lands them into the Fabric Lakehouse OneLake (Parquet in the Files area),
applying the Snowflake→Fabric type mapping to build the target schema.

Real execution requires ``pyarrow`` (Parquet serialisation) plus valid
Fabric credentials. Every table degrades gracefully: a missing dependency,
missing connection, or write failure is reported as a per-table status
rather than aborting the whole run.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from app.engine import snowflake_source_connector as sfsrc
from app.engine import synapse_source_connector as synsrc
from app.engine import fabric_connector as fabric
from app.models.source_model import SourceType
from app.services.client_service import ClientService
from app.services.type_mapping_service import TypeMappingService
from app.services.control_store import (
    ControlStore, WATERMARKS as _WATERMARKS, MOVEMENT_RUN_HISTORY as _MOVEMENT_RUN_HISTORY,
)
from app.services.metadata_service import MetadataService
from app.services import keyvault_service

logger = logging.getLogger(__name__)

_STORE_DIR = Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))

# Analytics sources this service can extract from + land into Fabric.
# Both connector modules expose an identical function shape (test_connection,
# list_databases/schemas/tables/views, get_table_columns), so callers below
# dispatch on ``conn.source_type`` rather than branching per-feature.
# SQL Server / Azure SQL reuse the same generic T-SQL connector as Azure
# Synapse — the module contains no Synapse-specific dialect, only standard
# INFORMATION_SCHEMA / sys.* system views shared by all three engines.
_ANALYTICS_SOURCE_TYPES = (SourceType.SNOWFLAKE, SourceType.AZURE_SYNAPSE, SourceType.SQL_SERVER, SourceType.AZURE_SQL)
# Client-supplied run ids must match MetadataService.generate_run_id().
_RUN_ID_RE = re.compile(r"^RUN_\d{8}_\d{6}_[0-9a-f]{8}$")
_SOURCE_CONNECTORS = {
    SourceType.SNOWFLAKE: sfsrc,
    SourceType.AZURE_SYNAPSE: synsrc,
    SourceType.SQL_SERVER: synsrc,
    SourceType.AZURE_SQL: synsrc,
}


def _qualify_col(conn, col: str) -> str:
    """Quote a column name, dialect-aware (Snowflake double-quotes, T-SQL brackets)."""
    if conn.source_type == SourceType.SNOWFLAKE:
        return f'"{col}"'
    return f"[{col}]"


def _qualify_table(conn, db: str, sch: str, tbl: str) -> str:
    """Fully-qualify a table name for a SELECT, dialect-aware.

    Snowflake needs a 3-part `"db"."schema"."table"` reference; a Synapse
    ``SourceConnection`` is already scoped to one database (like Azure SQL),
    so `[schema].[table]` is enough there.
    """
    if conn.source_type == SourceType.SNOWFLAKE:
        return f'"{db}"."{sch}"."{tbl}"'
    return f"[{sch}].[{tbl}]"


def _iter_source_batches(conn, query: str):
    """Yield pandas DataFrame batches from a Snowflake or Azure Synapse
    source connection — dialect-abstracted so callers don't need to know
    which SQL engine is behind ``conn``."""
    import pandas as pd  # noqa: PLC0415

    if conn.source_type == SourceType.SNOWFLAKE:
        c = sfsrc.get_snowflake_source_connection(conn)
        try:
            cur = c.cursor()
            cur.execute(query)
            try:
                for batch in cur.fetch_pandas_batches():
                    yield batch
            except Exception:  # noqa: BLE001 - arrow result unavailable
                rows = cur.fetchall()
                yield pd.DataFrame(rows, columns=[d[0] for d in cur.description])
            cur.close()
        finally:
            c.close()
    elif conn.source_type in (SourceType.AZURE_SYNAPSE, SourceType.SQL_SERVER, SourceType.AZURE_SQL):
        from app.engine.source_connector import get_source_connection  # noqa: PLC0415
        engine = get_source_connection(conn)
        try:
            for batch in pd.read_sql(query, engine, chunksize=50_000):
                yield batch
        finally:
            engine.dispose()
    else:
        raise ValueError(f"Unsupported source type for extraction: {conn.source_type}")


def _fetch_all_source(conn, query: str):
    """Read an entire query result into a single DataFrame (dialect-abstracted)."""
    import pandas as pd  # noqa: PLC0415
    batches = list(_iter_source_batches(conn, query))
    if not batches:
        return pd.DataFrame()
    return pd.concat(batches, ignore_index=True)

try:  # pragma: no cover - import guard
    import pyarrow as _pa  # noqa: F401
    import pyarrow.parquet as _pq  # noqa: F401
    PYARROW_AVAILABLE = True
except Exception:  # noqa: BLE001
    PYARROW_AVAILABLE = False

DEFAULT_ROW_LIMIT = 100_000


def _sanitize_for_delta(tbl):
    """Coerce all-NULL (pyarrow ``null``-typed) columns to nullable STRING.

    Delta Lake rejects the ``null`` data type, which pandas/pyarrow infer for
    columns that are entirely NULL. Cast those to string (values stay NULL)."""
    import pyarrow as pa  # noqa: PLC0415
    fields, changed = [], False
    for f in tbl.schema:
        if pa.types.is_null(f.type):
            fields.append(pa.field(f.name, pa.string()))
            changed = True
        else:
            fields.append(f)
    return tbl.cast(pa.schema(fields)) if changed else tbl


class FabricMigrationService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()
        self._types = TypeMappingService()
        self._control = ControlStore(self._clients)
        self._meta = MetadataService(self._clients)

    # ── config resolution ────────────────────────────────
    def _cfg(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        return cfg

    def _source_conn(self, client_id: str):
        """Resolve the active analytics source (Snowflake or Azure Synapse)."""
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
            raise ValueError("No Snowflake, Azure Synapse, SQL Server or Azure SQL source configured. Set it up on the Connection page.")
        return src.connection

    # Back-compat alias — several call sites and older code predate the
    # Synapse generalisation and still call this name.
    _snowflake_conn = _source_conn

    def _fabric_conn(self, client_id: str):
        cfg = self._cfg(client_id)
        if not cfg.fabric_env:
            raise ValueError("No Fabric destination configured. Set it up on the Connection page.")
        try:
            return keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    # ── per-layer target resolution ──────────────────────
    def _resolve_layer_target(self, client_id: str, layer: str):
        """Resolve the physical Fabric target for a medallion layer.

        Uses fabric_env.layer_targets[layer] when configured, else falls
        back to the single connection target (back-compat)."""
        fab = self._fabric_conn(client_id)
        env = self._cfg(client_id).fabric_env
        lt = (env.layer_targets or {}).get(layer) if env else None
        if lt and lt.item_name:
            it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
            return fabric.resolve_item_target(fab, it, lt.item_name), fab
        return fabric.resolve_target(fab), fab

    # ── watermark store (incremental high-water-mark) ────
    def _wm_path(self, client_id: str) -> Path:
        return _STORE_DIR / f"fabric_watermarks_{client_id}.json"

    def _load_watermarks(self, client_id: str) -> dict:
        fp = self._wm_path(client_id)
        if not fp.exists():
            return {}
        try:
            return json.loads(fp.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            return {}

    def get_watermarks(self, client_id: str) -> dict:
        # LH_Control.WATERMARKS is the primary source of truth once
        # configured. Uses read_rows_detailed() to tell a genuine Fabric
        # connectivity failure (ok=False -> fall back to local cache) apart
        # from a legitimate empty result (ok=True, rows=[] -> e.g. after
        # "Clean All Data"; must be trusted, not papered over with stale
        # cached watermarks that would otherwise cause incremental loads to
        # silently resume from watermarks that were deliberately cleared).
        if self._control.is_configured(client_id):
            result = self._control.read_rows_detailed(client_id, _WATERMARKS)
            if result["ok"]:
                return {r["key"]: {"value": r.get("value"), "updated_at": r.get("updated_at")}
                        for r in result["rows"]}
            logger.warning("LH_Control unreachable for watermarks (%s); falling back to local cache.",
                          result["message"])
        return self._load_watermarks(client_id)

    def _save_watermark(self, client_id: str, key: str, value) -> None:
        wm = self._load_watermarks(client_id)
        record = {"value": str(value), "updated_at": datetime.now(timezone.utc).isoformat()}
        wm[key] = record
        try:
            self._wm_path(client_id).write_text(json.dumps(wm, indent=2), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not persist watermark: %s", exc)
        self._control.write_rows(client_id, _WATERMARKS, [{"key": key, **record}],
                                  mode="merge", merge_keys=["key"])

    # ── Bronze ingestion (full + incremental, streamed to Delta) ──
    def ingest_bronze(
        self,
        client_id: str,
        items: list[dict],
        load_type: str = "full",
        incremental_column: Optional[str] = None,
        primary_key: Optional[str] = None,
        batch_add_audit: bool = True,
    ) -> dict:
        """Migrate RAW/BRONZE source tables into the Fabric Bronze Lakehouse
        as Delta tables. Streams in batches; never raises per-table.

        items: [{database, schema, table}]. ``load_type`` full|incremental.
        Incremental filters on ``incremental_column`` > stored watermark and
        MERGEs on ``primary_key`` (append when no PK).
        """
        results = []
        try:
            sconn = self._snowflake_conn(client_id)
            target, _ = self._resolve_layer_target(client_id, "bronze")
        except ValueError as exc:
            return {"success": False, "message": str(exc), "results": []}
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": f"Could not resolve Bronze target: {exc}", "results": []}

        if not fabric.DELTALAKE_AVAILABLE:
            return {"success": False,
                    "message": "deltalake is not installed on the server – cannot write Delta tables.",
                    "results": []}

        import pandas as pd  # noqa: PLC0415
        import pyarrow as pa  # noqa: PLC0415

        watermarks = self.get_watermarks(client_id)

        # Fabric portal link for the bronze item
        try:
            fab = self._fabric_conn(client_id)
            bronze_url = fabric.portal_url(target.get("item_type", ""), target["workspace_id"], target["item_id"])
        except Exception:  # noqa: BLE001
            bronze_url = ""

        for it in items:
            db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
            fqn = f"{db}.{sch}.{tbl}"
            # Prefer the per-table load_type/incremental_column/primary_key
            # (as configured in Job Configuration and carried on each item)
            # over the function-level defaults, which only apply when a
            # caller doesn't supply per-item values (e.g. direct API use).
            t_load_type = it.get("load_type") or load_type
            t_incremental_column = it.get("incremental_column") or incremental_column
            t_primary_key = it.get("primary_key") if it.get("primary_key") is not None else primary_key
            pk_cols = [c.strip() for c in (t_primary_key or "").split(",") if c.strip()]
            is_incremental = t_load_type == "incremental" and bool(t_incremental_column)
            entry = {"source": fqn, "target_table": tbl.lower(), "layer": "bronze",
                     "load_type": t_load_type, "status": "pending", "rows": 0,
                     "message": "", "fabric_url": bronze_url}
            wm_key = fqn
            prev_wm = (watermarks.get(wm_key) or {}).get("value") if is_incremental else None
            try:
                q = f"SELECT * FROM {_qualify_table(sconn, db, sch, tbl)}"
                if is_incremental and prev_wm is not None:
                    q += f" WHERE {_qualify_col(sconn, t_incremental_column)} > '{prev_wm}'"

                total_rows = 0
                new_wm = prev_wm
                first_write = True
                for bdf in _iter_source_batches(sconn, q):
                    if bdf is None or len(bdf) == 0:
                        continue
                    if batch_add_audit:
                        bdf = bdf.copy()
                        bdf["_LOADED_AT"] = datetime.now(timezone.utc)
                        bdf["_SOURCE_SCHEMA"] = sch
                        bdf["_SOURCE_TABLE"] = tbl
                    # Track watermark
                    if is_incremental and t_incremental_column in bdf.columns:
                        bmax = bdf[t_incremental_column].max()
                        if bmax is not None and (new_wm is None or str(bmax) > str(new_wm)):
                            new_wm = bmax
                    tbl_data = _sanitize_for_delta(pa.Table.from_pandas(bdf, preserve_index=False))

                    if is_incremental:
                        mode = "merge" if pk_cols else "append"
                        w = fabric.write_delta_to_lakehouse(fab, target, tbl, tbl_data,
                                                            mode=mode, merge_keys=pk_cols or None)
                    else:
                        # Full load: first batch overwrites, rest append
                        mode = "overwrite" if first_write else "append"
                        w = fabric.write_delta_to_lakehouse(fab, target, tbl, tbl_data, mode=mode)
                    if not w.get("success"):
                        raise RuntimeError(w.get("message", "Delta write failed"))
                    first_write = False
                    total_rows += len(bdf)

                entry["rows"] = total_rows
                if is_incremental and new_wm is not None and new_wm != prev_wm:
                    self._save_watermark(client_id, wm_key, new_wm)
                    entry["message"] = (f"Incremental: merged {total_rows:,} rows into bronze/{tbl.lower()} "
                                        f"(watermark → {new_wm}).")
                elif is_incremental:
                    entry["message"] = f"Incremental: no new rows since watermark {prev_wm}."
                else:
                    entry["message"] = f"Full load: wrote {total_rows:,} rows to bronze/{tbl.lower()} (Delta)."
                entry["status"] = "success"
            except Exception as exc:  # noqa: BLE001
                entry["status"] = "failed"
                entry["message"] = str(exc)
                logger.warning("Bronze ingest failed for %s: %s", fqn, exc)
            results.append(entry)

        done = sum(1 for r in results if r["status"] == "success")
        return {
            "success": bool(results) and done == len(results),
            "message": f"{done}/{len(results)} table(s) ingested into Bronze.",
            "results": results,
            "fabric_url": bronze_url,
        }

    # ── run-history store ────────────────────────────────
    def _runs_path(self, client_id: str) -> Path:
        return _STORE_DIR / f"fabric_runs_{client_id}.json"

    def _load_runs(self, client_id: str) -> list[dict]:
        fp = self._runs_path(client_id)
        if not fp.exists():
            return []
        try:
            return json.loads(fp.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            return []

    def get_runs(self, client_id: str) -> list[dict]:
        """Return medallion job run history, one summary per run_id, for
        Monitoring's "Fabric flow" panels (Live Jobs + Migration History).

        Fabric-first: reconstructed from LH_Control's metadata_job_run /
        metadata_job_run_table (the same tables the Run ID Inspector reads,
        and that ARE wiped by "Clean All Data"). Falls back to the local
        JSON cache only when LH_Control isn't configured for this client
        at all.

        Previously this read ONLY the local JSON cache file
        (fabric_runs_{client_id}.json), which is written on every run but
        never cleared by "Clean All Data" — so old runs (and tables from
        long-past runs) kept showing here forever, out of sync with the
        Run ID Inspector just above it on the same page, which reads
        LH_Control directly and IS accurate after a clean.
        """
        if self._control.is_configured(client_id):
            job_runs = self._meta.get_recent_run_ids(client_id, limit=100)
            summaries = []
            for run in job_runs:
                run_id = run.get("run_id")
                by_table: dict[str, dict] = {}
                for t in self._meta.get_run_tables(client_id, run_id):
                    fqn = t.get("source_fqn", "")
                    layer = (t.get("layer") or "bronze").lower()
                    tstatus = t.get("status")
                    lstatus = "success" if tstatus == "SUCCESS" else ("failed" if tstatus == "FAILED" else "pending")
                    rec = by_table.setdefault(fqn, {
                        "source": fqn,
                        "table": t.get("target_table", ""),
                        "run_id": run_id,
                        "landing_path": "",
                        "bronze": {"status": "pending", "rows": 0, "message": ""},
                        "silver": {"status": "skipped", "rows": 0, "message": ""},
                    })
                    if layer == "silver":
                        rec["silver"] = {
                            "status": lstatus,
                            "rows": t.get("rows_written") or t.get("rows_read") or 0,
                            "message": t.get("error_message") or "",
                        }
                    else:
                        rec["bronze"] = {
                            "status": lstatus,
                            "rows": t.get("rows_written") or t.get("rows_read") or 0,
                            "message": t.get("error_message") or "",
                        }
                results = list(by_table.values())
                bronze_ok = sum(1 for r in results if r["bronze"]["status"] == "success")
                silver_ok = sum(1 for r in results if r["silver"]["status"] == "success")
                summaries.append({
                    "run_id": run_id,
                    "run_at": run.get("started_at", ""),
                    "load_type": run.get("load_type", "full"),
                    "build_silver": run.get("build_silver", True),
                    "total": run.get("total_tables", len(results)),
                    "bronze_ok": run.get("success_count", bronze_ok),
                    "silver_ok": silver_ok,
                    "success": run.get("status") == "SUCCESS",
                    "results": results,
                    "message": run.get("message", ""),
                })
            return summaries
        return self._load_runs(client_id)

    def _append_run(self, client_id: str, record: dict) -> None:
        runs = self._load_runs(client_id)
        runs.insert(0, record)
        runs = runs[:100]
        try:
            self._runs_path(client_id).write_text(json.dumps(runs, indent=2, default=str), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not persist run history: %s", exc)

    @staticmethod
    def _new_run_id() -> str:
        return MetadataService.generate_run_id()

    # ── Silver build (Bronze Delta → cleansed/deduped/hashed Silver Delta) ──
    def _build_silver(self, sconn, silver_target, fab, table, bronze_df, pk_cols) -> dict:
        import pandas as pd  # noqa: PLC0415
        import pyarrow as pa  # noqa: PLC0415
        df = bronze_df.copy()
        business_cols = [c for c in df.columns if not c.startswith("_")]

        # Dedupe: keep latest by _LOADED_AT per PK (or drop exact dups)
        if pk_cols and all(k in df.columns for k in pk_cols):
            if "_LOADED_AT" in df.columns:
                df = df.sort_values("_LOADED_AT", ascending=False)
            df = df.drop_duplicates(subset=pk_cols, keep="first")
        else:
            df = df.drop_duplicates(subset=business_cols, keep="first")

        # Deterministic row hash over business columns
        def _row_hash(row):
            joined = "|".join("" if pd.isna(row[c]) else str(row[c]) for c in business_cols)
            return hashlib.md5(joined.encode("utf-8")).hexdigest()  # noqa: S324 (non-crypto use)
        df["_HASH_KEY"] = df.apply(_row_hash, axis=1) if len(df) else []
        df["_SILVER_LOADED_AT"] = datetime.now(timezone.utc)

        data = _sanitize_for_delta(pa.Table.from_pandas(df, preserve_index=False))
        w = fabric.write_delta_to_lakehouse(fab, silver_target, table, data, mode="overwrite")
        if not w.get("success"):
            return {"status": "failed", "rows": 0, "message": w.get("message", "Silver write failed")}
        tkey = (table or "").lower()
        return {"status": "success", "rows": int(len(df)),
                "message": f"Silver rebuilt: {len(df):,} rows (deduped, hashed) → silver/{tkey}.",
                "fabric_url": w.get("fabric_url", "")}

    # ── Enterprise medallion job: Bronze + Silver in one run ──
    def run_job(
        self,
        client_id: str,
        items: list[dict],
        load_type: str = "full",
        incremental_column: Optional[str] = None,
        primary_key: Optional[str] = None,
        build_silver: bool = True,
        run_id: Optional[str] = None,
    ) -> dict:
        """Run the medallion pipeline for selected tables under a single
        tracked run_id (date-stamped). The caller may supply ``run_id`` (same
        RUN_yyyyMMdd_HHmmss_<8-hex> format) so it can poll progress while
        this synchronous call is still running:

          1. Extract from Snowflake (streamed batches).
          2. Land immutable raw Parquet to
             Files/bronze/<source>/<table>/<run_id>/data_<n>.parquet
          3. Write/merge the Bronze Delta table (Tables/<table>) + audit cols.
          4. Build the Silver Delta table (dedupe + hash + audit) when
             build_silver is on.

        Never raises per-table; returns a run summary + per-table Bronze/Silver
        status, persisted to run history for tracking.
        """
        run_id = run_id if (run_id and _RUN_ID_RE.match(run_id)) else self._new_run_id()
        run_started_at = datetime.now(timezone.utc).isoformat()
        try:
            sconn = self._snowflake_conn(client_id)
            bronze_target, fab = self._resolve_layer_target(client_id, "bronze")
        except ValueError as exc:
            return {"success": False, "run_id": run_id, "message": str(exc), "results": []}
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "run_id": run_id, "message": f"Could not resolve Bronze target: {exc}", "results": []}

        if not fabric.DELTALAKE_AVAILABLE:
            return {"success": False, "run_id": run_id,
                    "message": "deltalake is not installed – cannot write Delta tables.", "results": []}

        # ── metadata: create tables + start batch record ──
        self._meta.start_job_run(client_id, run_id, len(items), load_type=load_type, build_silver=build_silver)

        silver_target = None
        if build_silver:
            try:
                silver_target, _ = self._resolve_layer_target(client_id, "silver")
            except Exception as exc:  # noqa: BLE001
                logger.warning("Silver target unresolved (%s) – Bronze only.", exc)
                silver_target = None

        import pandas as pd  # noqa: PLC0415
        import pyarrow as pa  # noqa: PLC0415
        import pyarrow.parquet as pq  # noqa: PLC0415

        source_system = (sconn.source_type.value if hasattr(sconn.source_type, "value")
                         else str(sconn.source_type)).lower()
        watermarks = self.get_watermarks(client_id)
        results = []

        for it in items:
            db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
            fqn = f"{db}.{sch}.{tbl}"
            # Prefer each table's own load_type/incremental_column/primary_key
            # (as configured in Job Configuration and carried on each item)
            # over the function-level defaults, which only apply when a
            # caller doesn't supply per-item values (e.g. direct API use).
            t_load_type = it.get("load_type") or load_type
            t_incremental_column = it.get("incremental_column") or incremental_column
            t_primary_key = it.get("primary_key") if it.get("primary_key") is not None else primary_key
            pk_cols = [c.strip() for c in (t_primary_key or "").split(",") if c.strip()]
            is_incremental = t_load_type == "incremental" and bool(t_incremental_column)
            tkey = tbl.lower()
            landing_dir = f"bronze/{source_system}/{tkey}/{run_id}"
            entry = {
                "source": fqn, "table": tbl, "run_id": run_id,
                "landing_path": f"Files/{landing_dir}/",
                "bronze": {"status": "pending", "rows": 0, "message": ""},
                "silver": {"status": "skipped", "rows": 0, "message": ""},
            }
            prev_wm = (watermarks.get(fqn) or {}).get("value") if is_incremental else None
            tbl_started_at = datetime.now(timezone.utc).isoformat()
            self._meta.start_table_run(client_id, run_id, fqn, tbl)
            try:
                q = f"SELECT * FROM {_qualify_table(sconn, db, sch, tbl)}"
                if is_incremental and prev_wm is not None:
                    q += f" WHERE {_qualify_col(sconn, t_incremental_column)} > '{prev_wm}'"

                total = 0
                new_wm = prev_wm
                first = True
                bidx = 0
                for bdf in _iter_source_batches(sconn, q):
                    if bdf is None or len(bdf) == 0:
                        continue
                    bdf = bdf.copy()
                    bdf["_LOADED_AT"] = datetime.now(timezone.utc)
                    bdf["_SOURCE_SCHEMA"] = sch
                    bdf["_SOURCE_TABLE"] = tbl
                    bdf["_RUN_ID"] = run_id
                    if is_incremental and t_incremental_column in bdf.columns:
                        bmax = bdf[t_incremental_column].max()
                        if bmax is not None and (new_wm is None or str(bmax) > str(new_wm)):
                            new_wm = bmax
                    tbl_data = _sanitize_for_delta(pa.Table.from_pandas(bdf, preserve_index=False))

                    # (2) Land immutable raw parquet for this run
                    buf = io.BytesIO()
                    pq.write_table(tbl_data, buf)
                    land = fabric.write_bytes_to_onelake(
                        fab, f"{landing_dir}/data_{bidx}.parquet", buf.getvalue(), target=bronze_target)
                    if not land.get("success"):
                        raise RuntimeError(f"Raw landing failed: {land.get('message','')}")

                    # (3) Bronze Delta table
                    if is_incremental:
                        mode = "merge" if pk_cols else "append"
                        w = fabric.write_delta_to_lakehouse(fab, bronze_target, tbl, tbl_data,
                                                            mode=mode, merge_keys=pk_cols or None)
                    else:
                        w = fabric.write_delta_to_lakehouse(fab, bronze_target, tbl, tbl_data,
                                                            mode="overwrite" if first else "append")
                    if not w.get("success"):
                        raise RuntimeError(w.get("message", "Bronze Delta write failed"))
                    first = False
                    bidx += 1
                    total += len(bdf)

                entry["bronze"]["status"] = "success"
                entry["bronze"]["rows"] = total
                entry["bronze"]["fabric_url"] = fabric.portal_url(
                    bronze_target.get("item_type", ""), bronze_target["workspace_id"], bronze_target["item_id"])
                if is_incremental:
                    if new_wm is not None and new_wm != prev_wm:
                        self._save_watermark(client_id, fqn, new_wm)
                    entry["bronze"]["message"] = (f"Incremental: {total:,} rows → bronze/{tkey}; landed at {entry['landing_path']}"
                                                  + (f"; watermark → {new_wm}" if new_wm != prev_wm else "; no new rows"))
                else:
                    entry["bronze"]["message"] = f"Full: {total:,} rows → bronze/{tkey}; landed at {entry['landing_path']}."

                # (4) Silver build from Bronze
                if build_silver and silver_target is not None:
                    rd = fabric.read_delta_table(fab, bronze_target, tbl)
                    if rd.get("success"):
                        sres = self._build_silver(sconn, silver_target, fab, tbl, rd["df"], pk_cols)
                        entry["silver"] = sres
                    else:
                        entry["silver"] = {"status": "failed", "rows": 0, "message": rd.get("message", "Bronze read failed")}
                elif build_silver:
                    entry["silver"] = {"status": "failed", "rows": 0, "message": "Silver lakehouse target not configured."}

                self._meta.complete_table_run(
                    client_id, run_id, fqn, "SUCCESS",
                    rows_read=total, rows_written=total, started_at=tbl_started_at,
                )
                if build_silver:
                    sstatus = "SUCCESS" if entry["silver"]["status"] == "success" else "FAILED"
                    self._meta.complete_table_run(
                        client_id, run_id, fqn, sstatus,
                        rows_read=entry["silver"].get("rows", 0), rows_written=entry["silver"].get("rows", 0),
                        started_at=tbl_started_at,
                        error_message="" if sstatus == "SUCCESS" else entry["silver"].get("message", ""),
                        layer="silver",
                    )
            except Exception as exc:  # noqa: BLE001
                entry["bronze"]["status"] = "failed"
                entry["bronze"]["message"] = str(exc)
                logger.warning("Job run failed for %s: %s", fqn, exc)
                self._meta.complete_table_run(
                    client_id, run_id, fqn, "FAILED",
                    started_at=tbl_started_at, error_message=str(exc),
                )
            results.append(entry)

        bronze_ok = sum(1 for r in results if r["bronze"]["status"] == "success")
        silver_ok = sum(1 for r in results if r["silver"]["status"] == "success")
        # ── metadata: finalise batch record ──
        self._meta.complete_job_run(
            client_id, run_id,
            success_count=bronze_ok,
            failed_count=len(results) - bronze_ok,
            started_at=run_started_at,
        )
        summary = {
            "run_id": run_id,
            "run_at": datetime.now(timezone.utc).isoformat(),
            "load_type": load_type,
            "build_silver": build_silver,
            "total": len(results),
            "bronze_ok": bronze_ok,
            "silver_ok": silver_ok,
            "success": bool(results) and bronze_ok == len(results) and (not build_silver or silver_ok == len(results)),
            "results": results,
        }
        self._append_run(client_id, summary)
        summary["message"] = (f"Run {run_id}: Bronze {bronze_ok}/{len(results)}"
                              + (f", Silver {silver_ok}/{len(results)}" if build_silver else "") + ".")
        return summary

    # ── Data Movement run-history store (separate from Data Migration) ──
    def _movement_runs_path(self, client_id: str) -> Path:
        return _STORE_DIR / f"fabric_movement_runs_{client_id}.json"

    def _load_movement_runs(self, client_id: str) -> list[dict]:
        fp = self._movement_runs_path(client_id)
        if not fp.exists():
            return []
        try:
            return json.loads(fp.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            return []

    def get_movement_runs(self, client_id: str) -> list[dict]:
        # LH_Control.MOVEMENT_RUN_HISTORY is the primary source of truth
        # once configured. Uses read_rows_detailed() so a genuine Fabric
        # connectivity failure (ok=False) falls back to the local JSON
        # cache, while a legitimate empty result (ok=True, rows=[] — e.g.
        # after "Clean All Data") is trusted as-is instead of being masked
        # by stale cached runs.
        if self._control.is_configured(client_id):
            result = self._control.read_rows_detailed(client_id, _MOVEMENT_RUN_HISTORY, json_cols={"results"})
            if result["ok"]:
                rows = result["rows"]
                rows.sort(key=lambda r: r.get("run_at") or "", reverse=True)
                return rows[:100]
            logger.warning("LH_Control unreachable for movement runs (%s); falling back to local cache.",
                          result["message"])
        return self._load_movement_runs(client_id)

    def _append_movement_run(self, client_id: str, record: dict) -> None:
        runs = self._load_movement_runs(client_id)
        runs.insert(0, record)
        runs = runs[:100]
        try:
            self._movement_runs_path(client_id).write_text(json.dumps(runs, indent=2, default=str), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not persist Data Movement run history: %s", exc)
        self._control.write_rows(client_id, _MOVEMENT_RUN_HISTORY, [record], mode="append")

    # ── Data Movement: Snowflake → Fabric with retries, duration, throughput ──
    def run_data_movement(
        self,
        client_id: str,
        items: list[dict],
        load_type: str = "full",
        incremental_column: Optional[str] = None,
        primary_key: Optional[str] = None,
        build_silver: bool = True,
        max_retries: int = 2,
        retry_backoff_seconds: float = 2.0,
    ) -> dict:
        """Dedicated Snowflake → Fabric Data Movement executor.

        Same medallion mechanics as ``run_job`` (immutable Files/ landing +
        Bronze Delta + optional Silver rebuild) plus enterprise operational
        concerns: per-table automatic retry with backoff, wall-clock duration,
        throughput (rows/sec), and a dedicated execution-history store used
        by the "Data Movement" module's monitoring/reporting UI.
        """
        import time as _time  # noqa: PLC0415

        run_id = self._new_run_id()
        run_started_at = datetime.now(timezone.utc).isoformat()
        run_started = _time.monotonic()
        try:
            sconn = self._snowflake_conn(client_id)
            bronze_target, fab = self._resolve_layer_target(client_id, "bronze")
        except ValueError as exc:
            return {"success": False, "run_id": run_id, "message": str(exc), "results": []}
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "run_id": run_id, "message": f"Could not resolve Bronze target: {exc}", "results": []}

        if not fabric.DELTALAKE_AVAILABLE:
            return {"success": False, "run_id": run_id,
                    "message": "deltalake is not installed – cannot write Delta tables.", "results": []}

        # ── metadata: create tables + start batch record ──
        self._meta.start_job_run(client_id, run_id, len(items), load_type=load_type, build_silver=build_silver)

        silver_target = None
        if build_silver:
            try:
                silver_target, _ = self._resolve_layer_target(client_id, "silver")
            except Exception as exc:  # noqa: BLE001
                logger.warning("Silver target unresolved (%s) – Bronze only.", exc)
                silver_target = None

        import pandas as pd  # noqa: PLC0415
        import pyarrow as pa  # noqa: PLC0415
        import pyarrow.parquet as pq  # noqa: PLC0415

        source_system = (sconn.source_type.value if hasattr(sconn.source_type, "value")
                         else str(sconn.source_type)).lower()
        watermarks = self.get_watermarks(client_id)
        results = []

        def _extract_and_load(db, sch, tbl, landing_dir, prev_wm, incr_col, pk_cols, is_incremental):
            """One attempt: extract from the source, land raw, write Bronze Delta."""
            q = f"SELECT * FROM {_qualify_table(sconn, db, sch, tbl)}"
            if is_incremental and prev_wm is not None:
                q += f" WHERE {_qualify_col(sconn, incr_col)} > '{prev_wm}'"
            total, new_wm, first, bidx = 0, prev_wm, True, 0
            for bdf in _iter_source_batches(sconn, q):
                if bdf is None or len(bdf) == 0:
                    continue
                bdf = bdf.copy()
                bdf["_LOADED_AT"] = datetime.now(timezone.utc)
                bdf["_SOURCE_SCHEMA"] = sch
                bdf["_SOURCE_TABLE"] = tbl
                bdf["_RUN_ID"] = run_id
                if is_incremental and incr_col in bdf.columns:
                    bmax = bdf[incr_col].max()
                    if bmax is not None and (new_wm is None or str(bmax) > str(new_wm)):
                        new_wm = bmax
                tbl_data = _sanitize_for_delta(pa.Table.from_pandas(bdf, preserve_index=False))

                buf = io.BytesIO()
                pq.write_table(tbl_data, buf)
                land = fabric.write_bytes_to_onelake(
                    fab, f"{landing_dir}/data_{bidx}.parquet", buf.getvalue(), target=bronze_target)
                if not land.get("success"):
                    raise RuntimeError(f"Raw landing failed: {land.get('message','')}")

                if is_incremental:
                    mode = "merge" if pk_cols else "append"
                    w = fabric.write_delta_to_lakehouse(fab, bronze_target, tbl, tbl_data,
                                                        mode=mode, merge_keys=pk_cols or None)
                else:
                    w = fabric.write_delta_to_lakehouse(fab, bronze_target, tbl, tbl_data,
                                                        mode="overwrite" if first else "append")
                if not w.get("success"):
                    raise RuntimeError(w.get("message", "Bronze Delta write failed"))
                first, bidx = False, bidx + 1
                total += len(bdf)
            return total, new_wm

        for it in items:
            db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
            fqn = f"{db}.{sch}.{tbl}"
            # Per-table overrides (e.g. sourced from the saved Job Configuration)
            # fall back to the batch-level defaults when not present.
            t_load_type = it.get("load_type") or load_type
            t_incr_col = it.get("incremental_column") or incremental_column
            t_primary_key = it.get("primary_key") if it.get("primary_key") is not None else primary_key
            pk_cols = [c.strip() for c in (t_primary_key or "").split(",") if c.strip()]
            is_incremental = t_load_type == "incremental" and bool(t_incr_col)
            landing_dir = f"bronze/{source_system}/{tbl.lower()}/{run_id}"
            entry = {
                "source": fqn, "table": tbl, "run_id": run_id,
                "landing_path": f"Files/{landing_dir}/", "attempts": 0,
                "duration_sec": 0.0, "throughput_rows_per_sec": 0.0,
                "bronze": {"status": "pending", "rows": 0, "message": ""},
                "silver": {"status": "skipped", "rows": 0, "message": ""},
            }
            prev_wm = (watermarks.get(fqn) or {}).get("value") if is_incremental else None
            table_started = _time.monotonic()
            tbl_started_at = datetime.now(timezone.utc).isoformat()
            last_error = None
            self._meta.start_table_run(client_id, run_id, fqn, tbl)

            for attempt in range(max_retries + 1):
                entry["attempts"] = attempt + 1
                try:
                    total, new_wm = _extract_and_load(db, sch, tbl, landing_dir, prev_wm, t_incr_col, pk_cols, is_incremental)
                    entry["bronze"]["status"] = "success"
                    entry["bronze"]["rows"] = total
                    entry["bronze"]["fabric_url"] = fabric.portal_url(
                        bronze_target.get("item_type", ""), bronze_target["workspace_id"], bronze_target["item_id"])
                    if is_incremental:
                        if new_wm is not None and new_wm != prev_wm:
                            self._save_watermark(client_id, fqn, new_wm)
                        entry["bronze"]["message"] = (f"Incremental: {total:,} rows → bronze/{tbl.lower()}"
                                                      + (f"; watermark → {new_wm}" if new_wm != prev_wm else "; no new rows"))
                    else:
                        entry["bronze"]["message"] = f"Full: {total:,} rows → bronze/{tbl.lower()}."
                    last_error = None
                    break
                except Exception as exc:  # noqa: BLE001
                    last_error = str(exc)
                    logger.warning("Data Movement attempt %d/%d failed for %s: %s",
                                   attempt + 1, max_retries + 1, fqn, exc)
                    if attempt < max_retries:
                        _time.sleep(retry_backoff_seconds * (attempt + 1))

            if last_error is not None:
                entry["bronze"]["status"] = "failed"
                entry["bronze"]["message"] = f"Failed after {entry['attempts']} attempt(s): {last_error}"
                self._meta.complete_table_run(
                    client_id, run_id, fqn, "FAILED",
                    attempts=entry["attempts"], started_at=tbl_started_at,
                    error_message=last_error,
                )
            else:
                if build_silver and silver_target is not None:
                    rd = fabric.read_delta_table(fab, bronze_target, tbl)
                    if rd.get("success"):
                        entry["silver"] = self._build_silver(sconn, silver_target, fab, tbl, rd["df"], pk_cols)
                    else:
                        entry["silver"] = {"status": "failed", "rows": 0, "message": rd.get("message", "Bronze read failed")}
                elif build_silver:
                    entry["silver"] = {"status": "failed", "rows": 0, "message": "Silver lakehouse target not configured."}
                self._meta.complete_table_run(
                    client_id, run_id, fqn, "SUCCESS",
                    rows_read=entry["bronze"]["rows"],
                    rows_written=entry["silver"].get("rows", entry["bronze"]["rows"]),
                    attempts=entry["attempts"], started_at=tbl_started_at,
                )
                if build_silver:
                    sstatus = "SUCCESS" if entry["silver"]["status"] == "success" else "FAILED"
                    self._meta.complete_table_run(
                        client_id, run_id, fqn, sstatus,
                        rows_read=entry["silver"].get("rows", 0), rows_written=entry["silver"].get("rows", 0),
                        attempts=entry["attempts"], started_at=tbl_started_at,
                        error_message="" if sstatus == "SUCCESS" else entry["silver"].get("message", ""),
                        layer="silver",
                    )

            duration = round(_time.monotonic() - table_started, 2)
            entry["duration_sec"] = duration
            rows_moved = entry["bronze"]["rows"]
            entry["throughput_rows_per_sec"] = round(rows_moved / duration, 1) if duration > 0 and rows_moved else 0.0
            results.append(entry)

        bronze_ok = sum(1 for r in results if r["bronze"]["status"] == "success")
        silver_ok = sum(1 for r in results if r["silver"]["status"] == "success")
        total_rows = sum(r["bronze"]["rows"] for r in results)
        run_duration = round(_time.monotonic() - run_started, 2)

        # ── metadata: finalise batch record ──
        self._meta.complete_job_run(
            client_id, run_id,
            success_count=bronze_ok,
            failed_count=len(results) - bronze_ok,
            started_at=run_started_at,
        )

        summary = {
            "run_id": run_id,
            "run_at": datetime.now(timezone.utc).isoformat(),
            "load_type": load_type,
            "build_silver": build_silver,
            "total": len(results),
            "bronze_ok": bronze_ok,
            "silver_ok": silver_ok,
            "total_rows": total_rows,
            "duration_sec": run_duration,
            "throughput_rows_per_sec": round(total_rows / run_duration, 1) if run_duration > 0 and total_rows else 0.0,
            "retried_tables": sum(1 for r in results if r["attempts"] > 1),
            "failed_tables": sum(1 for r in results if r["bronze"]["status"] == "failed"),
            "success": bool(results) and bronze_ok == len(results) and (not build_silver or silver_ok == len(results)),
            "results": results,
        }
        self._append_movement_run(client_id, summary)
        summary["message"] = (f"Run {run_id}: Bronze {bronze_ok}/{len(results)}"
                              + (f", Silver {silver_ok}/{len(results)}" if build_silver else "")
                              + f" · {total_rows:,} rows in {run_duration}s.")
        return summary

    # ── plan ─────────────────────────────────────────────
    def build_plan(self, client_id: str, items: list[dict]) -> dict:
        """items: [{database, schema, table}]. Returns per-table plan with
        mapped target schema and row estimate."""
        conn = self._source_conn(client_id)
        fab = self._fabric_conn(client_id)
        item_type = fab.item_type.value if hasattr(fab.item_type, "value") else str(fab.item_type)
        is_warehouse = item_type == "warehouse"
        entries = []
        cfg = self._cfg(client_id)
        overrides = cfg.fabric_type_overrides or {}
        connector = _SOURCE_CONNECTORS[conn.source_type]
        for it in items:
            db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
            cols = connector.get_table_columns(conn, db, sch, tbl)
            mapped = self._types.map_columns(cfg.migration_path, cols, warehouse=is_warehouse)
            for col in mapped:
                key = f"{sch}.{tbl}.{col['column_name']}"
                if key in overrides:
                    col["target_type"] = overrides[key]
                    col["overridden"] = True
            entries.append({
                "source": f"{db}.{sch}.{tbl}",
                "target_schema": fab.target_schema,
                "target_table": tbl.lower(),
                "column_count": len(mapped),
                "columns": mapped,
            })
        return {
            "target": {
                "workspace": fab.workspace,
                "lakehouse": fab.lakehouse,
                "item_type": fab.item_type.value if hasattr(fab.item_type, "value") else fab.item_type,
                "target_schema": fab.target_schema,
            },
            "tables": entries,
        }

    # ── run ──────────────────────────────────────────────
    def run(self, client_id: str, items: list[dict], row_limit: int = DEFAULT_ROW_LIMIT) -> dict:
        results = []
        try:
            conn = self._snowflake_conn(client_id)
            fab = self._fabric_conn(client_id)
        except ValueError as exc:
            return {"success": False, "message": str(exc), "results": []}

        if not PYARROW_AVAILABLE:
            return {"success": False,
                    "message": "pyarrow is not installed on the server – cannot serialise Parquet.",
                    "results": []}

        import pyarrow as pa
        import pyarrow.parquet as pq

        # Resolve the Fabric target once for the whole run (cheaper, and lets us
        # surface links even if individual writes fail).
        target = None
        try:
            target = fabric.resolve_target(fab)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": f"Could not resolve Fabric target: {exc}", "results": []}

        for it in items:
            db, sch, tbl = it.get("database"), it.get("schema"), it.get("table")
            fqn = f"{db}.{sch}.{tbl}"
            entry = {"source": fqn, "target_table": tbl.lower(), "status": "pending",
                     "rows": 0, "message": "", "fabric_url": "", "onelake_url": ""}
            try:
                # 1) Read from the source (no LIMIT when row_limit <= 0 → full table)
                is_snowflake = conn.source_type == SourceType.SNOWFLAKE
                q = f"SELECT * FROM {_qualify_table(conn, db, sch, tbl)}"
                if row_limit and int(row_limit) > 0:
                    if is_snowflake:
                        q += f" LIMIT {int(row_limit)}"
                    else:
                        q = q.replace("SELECT *", f"SELECT TOP {int(row_limit)} *", 1)
                df = _fetch_all_source(conn, q)
                entry["rows"] = int(len(df))

                # 2) Serialise to Parquet (drop the pandas index so the target
                #    schema matches the source columns exactly).
                buf = io.BytesIO()
                pq.write_table(pa.Table.from_pandas(df, preserve_index=False), buf)
                data = buf.getvalue()

                is_warehouse = str(target.get("item_type", "")).lower() == "warehouse"
                if is_warehouse:
                    # 3a) Stage Parquet in OneLake, then COPY INTO the Warehouse table
                    rel = f"_staging/{fab.target_schema}/{tbl}.parquet"
                    w = fabric.write_bytes_to_onelake(fab, rel, data, target=target)
                    if not w.get("success"):
                        entry["status"] = "failed"
                        entry["message"] = f"Staging upload failed: {w.get('message','')}"
                    else:
                        cols = _SOURCE_CONNECTORS[conn.source_type].get_table_columns(conn, db, sch, tbl)
                        mapped = self._types.map_columns(self._cfg(client_id).migration_path, cols, warehouse=True)
                        cp = fabric.copy_into_warehouse(
                            fab, fab.target_schema, tbl, mapped, w["onelake_url"], target=target,
                        )
                        if cp.get("success"):
                            entry["status"] = "success"
                            entry["rows"] = cp.get("rows_loaded", entry["rows"])
                            entry["message"] = cp["message"]
                            entry["fabric_url"] = w.get("fabric_url", "")
                            entry["onelake_url"] = w.get("onelake_url", "")
                        else:
                            entry["status"] = "failed"
                            entry["message"] = cp.get("message", "COPY INTO failed")
                else:
                    # 3b) Lakehouse: write Parquet directly to Files/<schema>/<table>.parquet
                    rel = f"{fab.target_schema}/{tbl}.parquet"
                    w = fabric.write_bytes_to_onelake(fab, rel, data, target=target)
                    if w.get("success"):
                        entry["status"] = "success"
                        entry["message"] = f"Wrote {entry['rows']:,} rows ({w['bytes']:,} bytes) to {w['path']}"
                        entry["fabric_url"] = w.get("fabric_url", "")
                        entry["onelake_url"] = w.get("onelake_url", "")
                    else:
                        entry["status"] = "failed"
                        entry["message"] = w.get("message", "OneLake write failed")
            except Exception as exc:  # noqa: BLE001
                entry["status"] = "failed"
                entry["message"] = str(exc)
                logger.warning("Migration failed for %s: %s", fqn, exc)
            results.append(entry)

        ok = all(r["status"] == "success" for r in results) and bool(results)
        done = sum(1 for r in results if r["status"] == "success")
        return {
            "success": ok,
            "message": f"{done}/{len(results)} table(s) migrated successfully.",
            "results": results,
            "fabric_url": fabric.portal_url(
                target.get("item_type", ""), target["workspace_id"], target["item_id"]
            ),
        }
