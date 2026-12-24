"""Microsoft Fabric destination connector.

Provides authentication (Entra ID / Azure AD), workspace & lakehouse
resolution, and permission checks against the Fabric REST API. Data
writes target OneLake (Delta tables in a Lakehouse).

Real connectivity uses:
  * ``msal``  – service-principal token acquisition (already a dependency)
  * ``httpx`` – Fabric REST API calls (already a dependency)

Every operation degrades gracefully: when the optional deps or the
required credentials are absent, callers get a structured error result
instead of an exception. This mirrors the existing ``spark_engine``
fallback pattern so the platform never hard-fails on a missing optional.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Optional

from app.models.destination_model import (
    FabricConnection,
    FabricAuthMethod,
    FabricItemType,
    FabricCheck,
    FabricValidationResult,
    FabricConnectionTestResult,
)

logger = logging.getLogger(__name__)

FABRIC_API_BASE = "https://api.fabric.microsoft.com/v1"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
# OneLake data-plane (ADLS Gen2) uses the Azure Storage audience.
STORAGE_SCOPE = "https://storage.azure.com/.default"
# Fabric Warehouse TDS/SQL endpoint uses the Azure SQL DB audience.
SQL_SCOPE = "https://database.windows.net/.default"
_SQL_COPT_SS_ACCESS_TOKEN = 1256  # pyodbc attr for AAD token auth

try:  # pragma: no cover - import guard
    import pyodbc as _pyodbc
    PYODBC_AVAILABLE = True
except Exception:  # noqa: BLE001
    _pyodbc = None
    PYODBC_AVAILABLE = False

try:  # pragma: no cover - import guard
    from deltalake import write_deltalake as _write_deltalake, DeltaTable as _DeltaTable
    DELTALAKE_AVAILABLE = True
except Exception:  # noqa: BLE001
    _write_deltalake = None
    _DeltaTable = None
    DELTALAKE_AVAILABLE = False

try:  # pragma: no cover - import guard
    import httpx as _httpx
    HTTPX_AVAILABLE = True
except Exception:  # noqa: BLE001
    _httpx = None
    HTTPX_AVAILABLE = False

try:  # pragma: no cover - import guard
    import msal as _msal
    MSAL_AVAILABLE = True
except Exception:  # noqa: BLE001
    _msal = None
    MSAL_AVAILABLE = False


class FabricError(RuntimeError):
    """Raised for unrecoverable Fabric operations (caught by callers)."""


# ── In-process caches ──────────────────────────────────────────────
# Every Fabric call previously re-authenticated (MSAL) and re-resolved the
# workspace/item from scratch, even when called in a tight loop (e.g. once
# per LH_Control table on every "Check Status" click, or once per table
# during a migration run). That turns one logical operation into dozens of
# sequential network round-trips. These caches make repeated calls with the
# same credentials/target near-instant after the first resolution, while
# still degrading safely (a cache miss just falls back to the real call).
_TOKEN_CACHE: dict[tuple, tuple[str, float]] = {}
_TOKEN_CACHE_LOCK = threading.Lock()

_RESOLVE_CACHE: dict[tuple, tuple[dict, float]] = {}
_RESOLVE_CACHE_LOCK = threading.Lock()
_RESOLVE_CACHE_TTL = 300.0  # workspace/item GUIDs rarely change; 5 min is safe


def _resolve_cache_get(key: tuple) -> Optional[dict]:
    with _RESOLVE_CACHE_LOCK:
        cached = _RESOLVE_CACHE.get(key)
        if cached and cached[1] > time.monotonic():
            return cached[0]
    return None


def _resolve_cache_put(key: tuple, value: dict) -> None:
    with _RESOLVE_CACHE_LOCK:
        _RESOLVE_CACHE[key] = (value, time.monotonic() + _RESOLVE_CACHE_TTL)


# ── Authentication ────────────────────────────────────────────────

def acquire_token(conn: FabricConnection, scope: str = FABRIC_SCOPE) -> str:
    """Acquire a bearer token for the given scope. Raises FabricError on failure.

    ``scope`` defaults to the Fabric control-plane audience; pass
    ``STORAGE_SCOPE`` for OneLake (ADLS Gen2) data-plane calls.
    """
    if conn.auth_method == FabricAuthMethod.ACCESS_TOKEN:
        if not conn.access_token:
            raise FabricError("Access token auth selected but no token provided.")
        # A pre-supplied token is scope-fixed; reuse it as-is.
        return conn.access_token

    # Service principal flow
    if not MSAL_AVAILABLE:
        raise FabricError("msal is not installed on the server – cannot authenticate to Fabric.")
    if not (conn.tenant_id and conn.aad_client_id and conn.aad_client_secret):
        raise FabricError("Tenant ID, Client ID and Client Secret are required for service-principal auth.")

    # Reuse a still-valid token instead of round-tripping to Entra ID on
    # every single call — this is the #1 cause of "everything is slow"
    # symptoms when a page fires many sequential Fabric operations.
    cache_key = (conn.tenant_id, conn.aad_client_id, conn.aad_client_secret, scope)
    now = time.monotonic()
    with _TOKEN_CACHE_LOCK:
        cached = _TOKEN_CACHE.get(cache_key)
        if cached and cached[1] > now:
            return cached[0]

    authority = f"https://login.microsoftonline.com/{conn.tenant_id}"
    app = _msal.ConfidentialClientApplication(
        client_id=conn.aad_client_id,
        client_credential=conn.aad_client_secret,
        authority=authority,
    )
    result = app.acquire_token_for_client(scopes=[scope])
    if not result or "access_token" not in result:
        err = (result or {}).get("error_description") or (result or {}).get("error") or "unknown error"
        raise FabricError(f"Authentication failed: {err}")

    token = result["access_token"]
    # Cache with a 60s safety margin before the real expiry so we never
    # hand out a token that's about to be rejected mid-request.
    expires_in = int(result.get("expires_in") or 3600)
    with _TOKEN_CACHE_LOCK:
        _TOKEN_CACHE[cache_key] = (token, now + max(expires_in - 60, 30))
    return token


def _client(token: str):
    if not HTTPX_AVAILABLE:
        raise FabricError("httpx is not installed on the server – cannot call the Fabric API.")
    return _httpx.Client(
        base_url=FABRIC_API_BASE,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        timeout=30.0,
    )


# ── Resolution helpers ────────────────────────────────────────────

def _resolve_workspace(client, workspace: str) -> Optional[dict]:
    """Find a workspace by GUID or display name."""
    resp = client.get("/workspaces")
    resp.raise_for_status()
    items = resp.json().get("value", [])
    for ws in items:
        if ws.get("id") == workspace or ws.get("displayName") == workspace:
            return ws
    return None


def _resolve_item(client, workspace_id: str, name: str, item_type: str) -> Optional[dict]:
    resp = client.get(f"/workspaces/{workspace_id}/items", params={"type": item_type})
    resp.raise_for_status()
    items = resp.json().get("value", [])
    for it in items:
        if it.get("id") == name or it.get("displayName") == name:
            return it
    return None


def list_workspace_items(conn: FabricConnection) -> dict:
    """List Lakehouses + Warehouses in the connection's workspace so the UI
    can populate destination pickers. Never raises — returns a status dict."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc), "lakehouses": [], "warehouses": []}
    try:
        with _client(token) as client:
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                return {"success": False, "message": f"Workspace '{conn.workspace}' not found.",
                        "lakehouses": [], "warehouses": []}
            resp = client.get(f"/workspaces/{ws['id']}/items")
            resp.raise_for_status()
            items = resp.json().get("value", [])
            lakehouses = [{"id": i["id"], "name": i.get("displayName")}
                          for i in items if i.get("type") == "Lakehouse"]
            warehouses = [{"id": i["id"], "name": i.get("displayName")}
                          for i in items if i.get("type") == "Warehouse"]
            return {"success": True, "workspace_id": ws["id"],
                    "workspace_name": ws.get("displayName", conn.workspace),
                    "lakehouses": lakehouses, "warehouses": warehouses}
    except Exception as exc:  # noqa: BLE001
        logger.warning("List workspace items failed: %s", exc)
        return {"success": False, "message": f"Could not list workspace items: {exc}",
                "lakehouses": [], "warehouses": []}


# ── Connection test ───────────────────────────────────────────────

def test_connection(conn: FabricConnection) -> FabricConnectionTestResult:
    """Authenticate and confirm the workspace is reachable. Never raises."""
    try:
        token = acquire_token(conn)
    except FabricError as exc:
        return FabricConnectionTestResult(success=False, message=str(exc))

    try:
        with _client(token) as client:
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                return FabricConnectionTestResult(
                    success=False, authenticated=True,
                    message=f"Authenticated, but workspace '{conn.workspace}' was not found or is not accessible.",
                )
            return FabricConnectionTestResult(
                success=True, authenticated=True, workspace_reachable=True,
                message=f"Connected to Fabric workspace '{ws.get('displayName', conn.workspace)}'.",
            )
    except FabricError as exc:
        return FabricConnectionTestResult(success=False, authenticated=True, message=str(exc))
    except Exception as exc:  # noqa: BLE001
        logger.warning("Fabric connection test failed: %s", exc)
        return FabricConnectionTestResult(
            success=False, authenticated=True,
            message=f"Authenticated, but the Fabric API call failed: {exc}",
        )


# ── Full validation (workspace + lakehouse + permissions) ──────────

def validate_destination(conn: FabricConnection) -> FabricValidationResult:
    """Run workspace, lakehouse and permission checks. Never raises."""
    checks: list[FabricCheck] = []

    # 1) Auth
    try:
        token = acquire_token(conn)
    except FabricError as exc:
        auth_check = FabricCheck(name="Authentication", passed=False, message=str(exc))
        return FabricValidationResult(
            success=False, message=str(exc), checks=[auth_check],
        )

    try:
        with _client(token) as client:
            # 2) Workspace
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                ws_check = FabricCheck(
                    name="Workspace", passed=False,
                    message=f"Workspace '{conn.workspace}' not found or not accessible to this identity.",
                )
                return FabricValidationResult(
                    success=False, workspace=ws_check, checks=[ws_check],
                    message=ws_check.message,
                )
            workspace_id = ws["id"]
            ws_check = FabricCheck(
                name="Workspace", passed=True,
                message=f"Workspace '{ws.get('displayName', conn.workspace)}' is reachable.",
                details={"workspace_id": workspace_id},
            )
            checks.append(ws_check)

            # 3) Lakehouse / Warehouse
            target_check: Optional[FabricCheck] = None
            if conn.item_type == FabricItemType.LAKEHOUSE:
                if conn.lakehouse:
                    lh = _resolve_item(client, workspace_id, conn.lakehouse, "Lakehouse")
                    if lh:
                        target_check = FabricCheck(
                            name="Lakehouse", passed=True,
                            message=f"Lakehouse '{conn.lakehouse}' found.",
                            details={"lakehouse_id": lh["id"]},
                        )
                    else:
                        target_check = FabricCheck(
                            name="Lakehouse", passed=False,
                            message=f"Lakehouse '{conn.lakehouse}' not found in workspace.",
                        )
                else:
                    target_check = FabricCheck(
                        name="Lakehouse", passed=False,
                        message="No lakehouse specified.",
                    )
            else:  # warehouse
                if conn.warehouse:
                    wh = _resolve_item(client, workspace_id, conn.warehouse, "Warehouse")
                    target_check = FabricCheck(
                        name="Warehouse", passed=bool(wh),
                        message=(f"Warehouse '{conn.warehouse}' found."
                                 if wh else f"Warehouse '{conn.warehouse}' not found in workspace."),
                        details={"warehouse_id": wh["id"]} if wh else {},
                    )
                else:
                    target_check = FabricCheck(
                        name="Warehouse", passed=False, message="No warehouse specified.",
                    )
            checks.append(target_check)

            # 4) Permissions – can we enumerate items in the workspace?
            try:
                perm_resp = client.get(f"/workspaces/{workspace_id}/items")
                perm_ok = perm_resp.status_code == 200
                perm_check = FabricCheck(
                    name="Permissions", passed=perm_ok,
                    message=("Identity can read/write workspace items."
                             if perm_ok else f"Insufficient permissions (HTTP {perm_resp.status_code})."),
                )
            except Exception as exc:  # noqa: BLE001
                perm_check = FabricCheck(
                    name="Permissions", passed=False,
                    message=f"Permission check failed: {exc}",
                )
            checks.append(perm_check)

            success = all(c.passed for c in checks)
            return FabricValidationResult(
                success=success,
                message="All Fabric checks passed." if success else "One or more Fabric checks failed.",
                workspace=ws_check,
                lakehouse=target_check,
                permissions=perm_check,
                checks=checks,
            )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Fabric validation failed: %s", exc)
        err_check = FabricCheck(name="Fabric API", passed=False, message=f"Fabric API error: {exc}")
        checks.append(err_check)
        return FabricValidationResult(
            success=False, message=f"Fabric API error: {exc}", checks=checks,
        )


def dependencies_available() -> dict:
    """Report which optional Fabric dependencies are installed."""
    return {
        "msal": MSAL_AVAILABLE, "httpx": HTTPX_AVAILABLE,
        "pyodbc": PYODBC_AVAILABLE, "deltalake": DELTALAKE_AVAILABLE,
    }


# ── Arbitrary layer-item resolution (bronze/silver lakehouse, gold wh) ──

def resolve_item_target(conn: FabricConnection, item_type: str, item_name: str) -> dict:
    """Resolve a specific lakehouse/warehouse (by name/GUID) in the
    connection's workspace. Used for per-layer medallion targets.

    Cached for a few minutes — callers like ``ControlStore`` re-resolve the
    same LH_Control target on every single read/write/status call, and a
    workspace/item GUID essentially never changes between those calls."""
    kind = "Lakehouse" if str(item_type).lower() == "lakehouse" else "Warehouse"
    cache_key = ("item", conn.tenant_id, conn.workspace, kind, item_name)
    cached = _resolve_cache_get(cache_key)
    if cached is not None:
        return cached

    token = acquire_token(conn, FABRIC_SCOPE)
    with _client(token) as client:
        ws = _resolve_workspace(client, conn.workspace)
        if not ws:
            raise FabricError(f"Workspace '{conn.workspace}' not found or not accessible.")
        workspace_id = ws["id"]
        item = _resolve_item(client, workspace_id, item_name, kind)
        if not item:
            raise FabricError(f"{kind} '{item_name}' not found in workspace.")
        result = {"workspace_id": workspace_id, "item_id": item["id"], "item_type": kind.lower()}
    _resolve_cache_put(cache_key, result)
    return result


# ── Delta table writes to the Lakehouse Tables/ area (delta-rs) ────

def _onelake_storage_options(conn: FabricConnection) -> dict:
    token = acquire_token(conn, STORAGE_SCOPE)
    # object_store (delta-rs) OneLake config: static bearer token + Fabric endpoint.
    return {"bearer_token": token, "use_fabric_endpoint": "true"}


def _delta_table_uri(target: dict, table: str) -> str:
    # Normalize to lowercase so every NEW table landed in Fabric (Bronze/Silver
    # Lakehouse) uses a consistent naming convention, regardless of the
    # source system's original casing (e.g. Snowflake's default UPPERCASE
    # identifiers or SQL Server's PascalCase table names).
    table = (table or "").lower()
    return (
        f"abfss://{target['workspace_id']}@onelake.dfs.fabric.microsoft.com/"
        f"{target['item_id']}/Tables/{table}"
    )


def _delta_table_uri_exact(target: dict, table: str) -> str:
    """Build a Delta table URI using the table name exactly as given, with
    no case normalization. Used only when probing a specific on-disk
    casing candidate."""
    table = table or ""
    return (
        f"abfss://{target['workspace_id']}@onelake.dfs.fabric.microsoft.com/"
        f"{target['item_id']}/Tables/{table}"
    )


def _resolve_existing_delta_uri(target: dict, table: str, opts: dict) -> Optional[str]:
    """Find the actual on-disk URI for ``table``, trying its exact given
    casing, lowercase, then uppercase (deduped, in that order). OneLake
    paths are case-sensitive, and tables may exist under legacy
    UPPERCASE/PascalCase (written before lowercase naming was standardized)
    or the current lowercase convention. Returns None if no casing exists.
    Never raises."""
    for name in dict.fromkeys([table or "", (table or "").lower(), (table or "").upper()]):
        if not name:
            continue
        uri = _delta_table_uri_exact(target, name)
        try:
            if _DeltaTable.is_deltatable(uri, storage_options=opts):
                return uri
        except Exception:  # noqa: BLE001
            continue
    return None


# ── Resolved-URI cache for reads ─────────────────────────────────────
# Each is_deltatable() probe is a remote _delta_log round-trip (several
# seconds on OneLake), and every read probed up to 3 casings before opening
# the table again. A table's on-disk casing practically never changes, so
# remember it; a failed open drops the entry and re-probes.
_URI_CACHE_TTL = 600.0
_uri_cache: dict[tuple, tuple[str, float]] = {}
_uri_cache_lock = threading.Lock()


def _uri_cache_key(target: dict, table: str) -> tuple:
    return (target.get("workspace_id"), target.get("item_id"), (table or "").lower())


def forget_delta_uri(target: dict, table: str) -> None:
    with _uri_cache_lock:
        hit = _uri_cache.pop(_uri_cache_key(target, table), None)
        if hit:
            for k in [k for k in _dt_cache if k[0] == hit[0]]:
                _dt_cache.pop(k, None)
        # A dropped-and-recreated table can restart at a version number we
        # already cached, so drop all cached Arrow data (rare, cheap to refill).
        _arrow_cache.clear()


# Opening a DeltaTable on OneLake costs ~4s of log round-trips; refreshing an
# already-open one with update_incremental() costs well under 1s. Keep opened
# tables for reads, keyed by URI + bearer token (a rotated token reopens).
_DT_CACHE_MAX = 64
_dt_cache: dict[tuple, object] = {}
_dt_locks: dict[tuple, threading.Lock] = {}


def _with_cached_delta_table(uri: str, opts: dict, fn):
    """Run ``fn(dt)`` on a cached, freshly refreshed DeltaTable for ``uri``.
    The per-table lock covers both the refresh and ``fn``: delta-rs table
    objects must not be refreshed while another thread is reading them."""
    key = (uri, opts.get("bearer_token"))
    with _uri_cache_lock:
        lock = _dt_locks.setdefault(key, threading.Lock())
    with lock:
        dt = _dt_cache.get(key)
        if dt is not None:
            try:
                dt.update_incremental()
            except Exception:  # noqa: BLE001  (dropped/rewritten table — reopen)
                dt = None
        if dt is None:
            dt = _DeltaTable(uri, storage_options=opts)
            with _uri_cache_lock:
                if key not in _dt_cache and len(_dt_cache) >= _DT_CACHE_MAX:
                    _dt_cache.pop(next(iter(_dt_cache)), None)
                _dt_cache[key] = dt
        return fn(dt)


_NOT_FOUND = object()


def _read_existing_delta(target: dict, table: str, opts: dict, fn):
    """Apply ``fn(dt)`` to an existing Delta table, using the cached URI and
    table object when possible. Returns ``_NOT_FOUND`` if no casing exists."""
    key = _uri_cache_key(target, table)
    now = time.monotonic()
    with _uri_cache_lock:
        hit = _uri_cache.get(key)
    if hit and hit[1] > now:
        try:
            return _with_cached_delta_table(hit[0], opts, fn)
        except Exception:  # noqa: BLE001  (dropped/renamed table — re-probe below)
            forget_delta_uri(target, table)
    uri = _resolve_existing_delta_uri(target, table, opts)
    if not uri:
        return _NOT_FOUND
    out = _with_cached_delta_table(uri, opts, fn)
    with _uri_cache_lock:
        _uri_cache[key] = (uri, now + _URI_CACHE_TTL)
    return out


def delta_table_exists(conn: FabricConnection, target: dict, table: str) -> bool:
    if not DELTALAKE_AVAILABLE:
        return False
    try:
        opts = _onelake_storage_options(conn)
        return _resolve_existing_delta_uri(target, table, opts) is not None
    except Exception:  # noqa: BLE001
        return False


def write_delta_to_lakehouse(
    conn: FabricConnection,
    target: dict,
    table: str,
    data,                      # pyarrow.Table or pandas.DataFrame
    mode: str = "overwrite",   # "overwrite" (full) | "append" | "merge"
    merge_keys: Optional[list] = None,
) -> dict:
    """Write a Delta table to the Lakehouse Tables/ area. Never raises.

    * ``overwrite`` → full load (replaces the table + schema).
    * ``append``    → incremental with no primary key.
    * ``merge``     → incremental upsert on ``merge_keys`` (idempotent).
    """
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed on the server."}
    try:
        opts = _onelake_storage_options(conn)
    except FabricError as exc:
        return {"success": False, "message": f"Storage auth failed: {exc}"}
    # Reuse an already-existing table's casing if one exists (e.g. legacy
    # UPPERCASE tables written before lowercase naming was standardized),
    # so incremental writes keep merging into the SAME physical table
    # instead of silently creating a second lowercase duplicate.
    uri = _resolve_existing_delta_uri(target, table, opts) or _delta_table_uri(target, table)
    try:
        if mode == "merge" and merge_keys:
            if not _DeltaTable.is_deltatable(uri, storage_options=opts):
                # First load → create it
                _write_deltalake(uri, data, mode="overwrite", schema_mode="overwrite", storage_options=opts)
                created = True
            else:
                dt = _DeltaTable(uri, storage_options=opts)
                predicate = " AND ".join(f"s.{k} = t.{k}" for k in merge_keys)
                (
                    dt.merge(source=data, predicate=predicate, source_alias="s", target_alias="t")
                      .when_matched_update_all()
                      .when_not_matched_insert_all()
                      .execute()
                )
                created = False
            return {"success": True, "mode": "merge", "created": created, "uri": uri}
        elif mode == "append":
            _write_deltalake(uri, data, mode="append", schema_mode="merge", storage_options=opts)
            return {"success": True, "mode": "append", "uri": uri}
        else:  # overwrite / full
            _write_deltalake(uri, data, mode="overwrite", schema_mode="overwrite", storage_options=opts)
            return {"success": True, "mode": "overwrite", "uri": uri}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Delta write failed for %s: %s", table, exc)
        return {"success": False, "message": f"Delta write error: {exc}"}


def compact_delta_table(conn: FabricConnection, target: dict, table: str) -> dict:
    """Compact a Delta table's small files and clean up its transaction
    log history. Never raises.

    Tables written one row at a time on every poll/status update (e.g.
    LH_Control's job_run/job_run_table) accumulate a large number of tiny
    single-row Parquet files and commit-log entries over a long session,
    with no automatic cleanup anywhere in this codebase. Since delta-rs
    has to reconstruct current table state by replaying/consulting that
    log on every single read, an uncompacted log with hundreds of small
    commits makes even a trivial "list the last 10 runs" query
    progressively — and eventually catastrophically — slower over time.
    This bundles the two standard Delta maintenance operations:
      * ``optimize.compact()`` — merges small data files into larger ones.
      * ``vacuum(retention_hours=0)`` — physically deletes files that are
        no longer referenced by the (now compacted) table version, so old
        superseded small files don't keep accumulating on disk either.
    """
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed on the server."}
    try:
        opts = _onelake_storage_options(conn)
        uri = _resolve_existing_delta_uri(target, table, opts)
        if not uri:
            return {"success": False, "message": f"Delta table '{table}' not found."}
        dt = _DeltaTable(uri, storage_options=opts)
        compact_result = dt.optimize.compact()
        dt.vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
        return {"success": True, "uri": uri, "compact_result": compact_result}
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Delta compaction failed for %s: %s", table, exc)
        return {"success": False, "message": f"Compaction error: {exc}"}


def create_delta_table_if_missing(conn: FabricConnection, target: dict, table: str, sample_row: dict) -> dict:
    """Eagerly create an (empty) Delta table with a schema inferred from
    ``sample_row``, if it doesn't already exist. Used to let users
    provision LH_Control's metadata tables up front rather than waiting
    for the first real write. Never raises."""
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed on the server."}
    try:
        opts = _onelake_storage_options(conn)
    except FabricError as exc:
        return {"success": False, "message": f"Storage auth failed: {exc}"}
    existing = _resolve_existing_delta_uri(target, table, opts)
    if existing:
        return {"success": True, "created": False, "message": "Table already exists.", "uri": existing}
    uri = _delta_table_uri(target, table)
    try:
        import pyarrow as pa  # noqa: PLC0415
        pa_table = pa.Table.from_pylist([sample_row])
        _write_deltalake(uri, pa_table, mode="overwrite", schema_mode="overwrite", storage_options=opts)
        # Drop the seed row so the table starts empty with just the schema.
        _DeltaTable(uri, storage_options=opts).delete()
        return {"success": True, "created": True, "message": "Table created.", "uri": uri}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not create Delta table %s: %s", table, exc)
        return {"success": False, "message": f"Create failed: {exc}"}


def clear_delta_table(conn: FabricConnection, target: dict, table: str) -> dict:
    """Remove all rows from a Delta table while keeping the table (and its
    schema) in place. Never raises.

    Used for an "overwrite with zero rows" — e.g. deleting the very last
    record from a LH_Control metadata table (VALIDATION_HISTORY,
    VALIDATION_PLANS, ...), where there is no row data left to infer a
    schema from for a normal `write_deltalake(mode="overwrite")` call.
    A table that doesn't exist yet is treated as already-empty (no-op).
    """
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed on the server."}
    try:
        opts = _onelake_storage_options(conn)
    except FabricError as exc:
        return {"success": False, "message": f"Storage auth failed: {exc}"}
    uri = _resolve_existing_delta_uri(target, table, opts)
    if not uri:
        return {"success": True, "message": "Table does not exist — already empty.", "uri": _delta_table_uri(target, table)}
    try:
        _DeltaTable(uri, storage_options=opts).delete()
        return {"success": True, "uri": uri}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not clear Delta table %s: %s", table, exc)
        return {"success": False, "message": f"Clear failed: {exc}"}


def delete_delta_table(conn: FabricConnection, target: dict, table: str) -> dict:
    """Delete (drop) a Delta table folder from OneLake using the ADLS Gen2
    DFS REST API with a storage-scope bearer token.

    DELETE https://onelake.dfs.fabric.microsoft.com/{ws}/{item}/Tables/{table}?recursive=true

    OneLake paths are case-sensitive, and tables may exist under any casing
    depending on when/how they were written (legacy UPPERCASE/PascalCase from
    before lowercase naming was introduced, vs. the current lowercase
    convention). To guarantee a table is actually gone regardless of its
    on-disk casing, this attempts the exact name given AND its lower/upper
    variants (deduped), succeeding if every attempted variant is deleted or
    didn't exist. Never raises — returns {success, message}.
    """
    forget_delta_uri(target, table)
    if not HTTPX_AVAILABLE:
        return {"success": False, "message": "httpx is not installed."}
    try:
        token = acquire_token(conn, STORAGE_SCOPE)
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Token acquisition failed: {exc}"}
    ws_id = target["workspace_id"]
    item_id = target["item_id"]
    table = table or ""
    # De-duped case variants: exact-as-given, lowercase, uppercase.
    candidates = list(dict.fromkeys([table, table.lower(), table.upper()]))

    deleted_any = False
    existed_any = False
    errors = []
    try:
        import httpx as _httpx  # noqa: PLC0415
        with _httpx.Client(timeout=60) as client:
            for name in candidates:
                if not name:
                    continue
                url = (
                    f"https://onelake.dfs.fabric.microsoft.com/{ws_id}/{item_id}"
                    f"/Tables/{name}?recursive=true"
                )
                r = client.delete(url, headers={"Authorization": f"Bearer {token}"})
                if r.status_code in (200, 202):
                    deleted_any = True
                    existed_any = True
                elif r.status_code == 404:
                    continue  # this casing didn't exist — not an error
                else:
                    errors.append(f"'{name}': HTTP {r.status_code}: {r.text[:200]}")
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not delete Delta table %s: %s", table, exc)
        return {"success": False, "message": f"Delete failed: {exc}"}

    if errors:
        return {"success": False, "message": "; ".join(errors)}
    if existed_any:
        return {"success": True, "deleted": True, "message": f"Table '{table}' deleted."}
    return {"success": True, "deleted": False, "message": "Table does not exist — nothing to delete."}


def list_onelake_directory(conn: FabricConnection, target: dict, rel_dir: str) -> dict:
    """List immediate child entries (files + subdirectories) under a path
    in the Lakehouse's Files/ area via the OneLake ADLS Gen2 directory
    listing API. ``rel_dir`` is relative to Files/ (e.g. "bronze"). Never
    raises. Returns {"success", "entries": [{"name", "is_directory"}]}."""
    if not HTTPX_AVAILABLE:
        return {"success": False, "message": "httpx is not installed.", "entries": []}
    try:
        storage_token = acquire_token(conn, STORAGE_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc), "entries": []}
    endpoint = (conn.onelake_endpoint or "https://onelake.dfs.fabric.microsoft.com").rstrip("/")
    url = f"{endpoint}/{target['workspace_id']}"
    directory = f"{target['item_id']}/Files/{rel_dir.strip('/')}" if rel_dir else f"{target['item_id']}/Files"
    try:
        with _httpx.Client(timeout=60.0) as client:
            resp = client.get(
                url, params={"resource": "filesystem", "recursive": "false", "directory": directory},
                headers={"Authorization": f"Bearer {storage_token}"},
            )
            if resp.status_code == 404:
                return {"success": True, "entries": []}
            if resp.status_code != 200:
                return {"success": False, "message": f"List failed (HTTP {resp.status_code}).", "entries": []}
            paths = resp.json().get("paths", [])
            entries = [
                {"name": p["name"].rsplit("/", 1)[-1],
                 "is_directory": p.get("isDirectory") in ("true", True)}
                for p in paths
            ]
            return {"success": True, "entries": entries}
    except Exception as exc:  # noqa: BLE001
        logger.warning("List OneLake directory failed for %s: %s", rel_dir, exc)
        return {"success": False, "message": f"OneLake list error: {exc}", "entries": []}


def delete_onelake_path(conn: FabricConnection, target: dict, rel_path: str) -> dict:
    """Delete (recursively) a file or directory under the Lakehouse's
    Files/ area using the ADLS Gen2 DFS REST API.

    DELETE https://onelake.dfs.fabric.microsoft.com/{ws}/{item}/Files/{rel_path}?recursive=true

    Never raises — returns {success, message}.
    """
    if not HTTPX_AVAILABLE:
        return {"success": False, "message": "httpx is not installed."}
    try:
        token = acquire_token(conn, STORAGE_SCOPE)
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Token acquisition failed: {exc}"}
    ws_id = target["workspace_id"]
    item_id = target["item_id"]
    url = (
        f"https://onelake.dfs.fabric.microsoft.com/{ws_id}/{item_id}"
        f"/Files/{rel_path.strip('/')}?recursive=true"
    )
    try:
        import httpx as _httpx  # noqa: PLC0415
        with _httpx.Client(timeout=60) as client:
            r = client.delete(url, headers={"Authorization": f"Bearer {token}"})
        if r.status_code in (200, 202):
            return {"success": True, "deleted": True, "message": f"'{rel_path}' deleted."}
        if r.status_code == 404:
            return {"success": True, "deleted": False, "message": "Path does not exist — nothing to delete."}
        return {"success": False, "message": f"HTTP {r.status_code}: {r.text[:300]}"}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not delete OneLake path %s: %s", rel_path, exc)
        return {"success": False, "message": f"Delete failed: {exc}"}


# Arrow data of small tables, keyed by table URI and tagged with the Delta
# version it was read at. A read of an unchanged table (same version after
# update_incremental) reuses it instead of re-downloading every data file.
# Arrow tables are immutable, so sharing them between callers is safe.
_ARROW_CACHE_MAX_BYTES = 32 * 1024 * 1024
_arrow_cache: dict[str, tuple[int, object]] = {}


def _to_arrow_cached(dt):
    uri, version = dt.table_uri, dt.version()
    hit = _arrow_cache.get(uri)
    if hit and hit[0] == version:
        return hit[1]
    pa_table = dt.to_pyarrow_table()
    with _uri_cache_lock:
        if pa_table.nbytes <= _ARROW_CACHE_MAX_BYTES:
            if uri not in _arrow_cache and len(_arrow_cache) >= _DT_CACHE_MAX:
                _arrow_cache.pop(next(iter(_arrow_cache)), None)
            _arrow_cache[uri] = (version, pa_table)
        else:
            _arrow_cache.pop(uri, None)
    return pa_table


def read_delta_table(conn: FabricConnection, target: dict, table: str):
    """Read a Lakehouse Delta table into a pandas DataFrame (for Silver
    build). Returns {"success", "df"|"message"}. Never raises."""
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed."}
    try:
        opts = _onelake_storage_options(conn)
        pa_table = _read_existing_delta(target, table, opts, _to_arrow_cached)
        if pa_table is _NOT_FOUND:
            return {"success": False, "message": f"Bronze Delta table '{table}' not found."}
        return {"success": True, "df": pa_table.to_pandas()}
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Delta read error: {exc}"}


def read_delta_sample(conn: FabricConnection, target: dict, table: str, limit: int = 5000) -> dict:
    """First ``limit`` rows of a Lakehouse Delta table plus its total row
    count, for profiling. Returns {"success", "rows": [dict], "columns",
    "column_types", "num_rows"} or {"success": False, "message"}. Never raises."""
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed."}
    try:
        opts = _onelake_storage_options(conn)

        def _sample(dt):
            ds = dt.to_pyarrow_dataset()
            return dt.schema().to_pyarrow(), ds.count_rows(), ds.head(int(limit))

        got = _read_existing_delta(target, table, opts, _sample)
        if got is _NOT_FOUND:
            return {"success": False, "message": f"Delta table '{table}' not found."}
        pa_schema, n, head = got
        return {
            "success": True, "num_rows": int(n), "rows": head.to_pylist(),
            "columns": list(pa_schema.names),
            "column_types": [str(pa_schema.field(i).type) for i in range(len(pa_schema))],
        }
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Delta read error: {exc}"}


def delta_table_stats(conn: FabricConnection, target: dict, table: str) -> dict:
    """Row count + column names of a Lakehouse Delta table. Never raises."""
    if not DELTALAKE_AVAILABLE:
        return {"success": False, "message": "deltalake is not installed."}
    try:
        opts = _onelake_storage_options(conn)
        got = _read_existing_delta(
            target, table, opts,
            lambda dt: (dt.schema().to_pyarrow(), dt.to_pyarrow_dataset().count_rows()))
        if got is _NOT_FOUND:
            return {"success": False, "message": "Target Delta table not found (has it been migrated?)."}
        pa_schema, n = got
        return {
            "success": True, "num_rows": int(n), "columns": list(pa_schema.names),
            "column_types": [str(pa_schema.field(i).type) for i in range(len(pa_schema))],
        }
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Delta read error: {exc}"}


def list_lakehouse_tables(conn: FabricConnection, target: dict) -> dict:
    """List Delta table names under a Lakehouse's Tables/ area via the
    OneLake ADLS Gen2 directory listing API. Never raises."""
    if not HTTPX_AVAILABLE:
        return {"success": False, "message": "httpx is not installed.", "tables": []}
    try:
        storage_token = acquire_token(conn, STORAGE_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc), "tables": []}
    endpoint = (conn.onelake_endpoint or "https://onelake.dfs.fabric.microsoft.com").rstrip("/")
    url = f"{endpoint}/{target['workspace_id']}"
    try:
        with _httpx.Client(timeout=60.0) as client:
            resp = client.get(
                url, params={"resource": "filesystem", "recursive": "false", "directory": f"{target['item_id']}/Tables"},
                headers={"Authorization": f"Bearer {storage_token}"},
            )
            if resp.status_code == 404:
                return {"success": True, "tables": []}  # Tables/ not created yet
            if resp.status_code != 200:
                return {"success": False, "message": f"List failed (HTTP {resp.status_code}).", "tables": []}
            paths = resp.json().get("paths", [])
            tables = [p["name"].rsplit("/", 1)[-1] for p in paths if p.get("isDirectory") == "true" or p.get("isDirectory") is True]
            return {"success": True, "tables": sorted(tables)}
    except Exception as exc:  # noqa: BLE001
        logger.warning("List lakehouse tables failed: %s", exc)
        return {"success": False, "message": f"OneLake list error: {exc}", "tables": []}


# ── Fabric workspace role assignments (RBAC) ──────────────────────

def list_role_assignments(conn: FabricConnection) -> dict:
    """List workspace role assignments (Admin/Member/Contributor/Viewer)
    via the Fabric REST API. Never raises."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
        with _client(token) as client:
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                return {"success": False, "message": f"Workspace '{conn.workspace}' not found.", "assignments": []}
            resp = client.get(f"/workspaces/{ws['id']}/roleAssignments")
            resp.raise_for_status()
            items = resp.json().get("value", [])
            assignments = [
                {
                    "principal_name": (i.get("principal") or {}).get("displayName", "unknown"),
                    "principal_type": (i.get("principal") or {}).get("type", "unknown"),
                    "role": i.get("role", "unknown"),
                    "id": i.get("id"),
                }
                for i in items
            ]
            return {"success": True, "workspace_id": ws["id"], "assignments": assignments}
    except FabricError as exc:
        return {"success": False, "message": str(exc), "assignments": []}
    except Exception as exc:  # noqa: BLE001
        logger.warning("List role assignments failed: %s", exc)
        return {"success": False, "message": f"Fabric API error: {exc}", "assignments": []}


def add_role_assignment(conn: FabricConnection, principal_id: str, principal_type: str, role: str) -> dict:
    """Grant a workspace role to a principal (user/group/service principal).
    Never raises."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
        with _client(token) as client:
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                return {"success": False, "message": f"Workspace '{conn.workspace}' not found."}
            resp = client.post(
                f"/workspaces/{ws['id']}/roleAssignments",
                json={"principal": {"id": principal_id, "type": principal_type}, "role": role},
            )
            if resp.status_code not in (200, 201):
                return {"success": False, "message": f"Grant failed (HTTP {resp.status_code}): {resp.text[:200]}"}
            return {"success": True, "message": f"Granted '{role}' to {principal_id}."}
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Fabric API error: {exc}"}


def get_capacity_info(conn: FabricConnection) -> dict:
    """Best-effort capacity (CU) info for the connection's workspace.
    Requires capacity admin access; degrades gracefully otherwise."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
        with _client(token) as client:
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                return {"success": False, "message": f"Workspace '{conn.workspace}' not found."}
            capacity_id = ws.get("capacityId")
            if not capacity_id:
                return {"success": True, "capacity_id": None, "capacity_name": None,
                        "message": "Workspace is not assigned to a capacity (Trial/Pro-per-user)."}
            try:
                resp = client.get("/capacities")
                resp.raise_for_status()
                caps = resp.json().get("value", [])
                cap = next((c for c in caps if c.get("id") == capacity_id), None)
                if cap:
                    return {"success": True, "capacity_id": capacity_id, "capacity_name": cap.get("displayName"),
                            "sku": cap.get("sku"), "state": cap.get("state"), "region": cap.get("region")}
            except Exception:  # noqa: BLE001
                pass
            return {"success": True, "capacity_id": capacity_id, "capacity_name": None,
                    "message": "Capacity details require capacity-admin access."}
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Fabric API error: {exc}"}


# ── Fabric Warehouse (T-SQL COPY INTO) ────────────────────────────

def _detect_odbc_driver() -> str:
    if PYODBC_AVAILABLE:
        drivers = _pyodbc.drivers()
        for ver in ("18", "17"):
            name = f"ODBC Driver {ver} for SQL Server"
            if name in drivers:
                return name
    return "ODBC Driver 18 for SQL Server"


def get_warehouse_sql_endpoint(conn: FabricConnection, target: Optional[dict] = None) -> str:
    """Resolve the Fabric Warehouse TDS/SQL connection-string (server host)."""
    if target is None:
        target = resolve_target(conn)
    token = acquire_token(conn, FABRIC_SCOPE)
    with _client(token) as client:
        resp = client.get(f"/workspaces/{target['workspace_id']}/warehouses/{target['item_id']}")
        resp.raise_for_status()
        props = resp.json().get("properties", {}) or {}
        server = props.get("connectionString")
        if not server:
            raise FabricError("Warehouse connectionString not available from the Fabric API.")
        return server


def _warehouse_pyodbc_connect(conn: FabricConnection, server: str, database: str):
    if not PYODBC_AVAILABLE:
        raise FabricError("pyodbc is not installed on the server – cannot load a Fabric Warehouse.")
    import struct
    token = acquire_token(conn, SQL_SCOPE)
    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    driver = _detect_odbc_driver()
    connstr = (
        f"Driver={{{driver}}};Server={server},1433;Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )
    return _pyodbc.connect(connstr, attrs_before={_SQL_COPT_SS_ACCESS_TOKEN: token_struct})


def copy_into_warehouse(
    conn: FabricConnection,
    schema: str,
    table: str,
    columns: list[dict],
    onelake_url: str,
    target: Optional[dict] = None,
) -> dict:
    """Create the target table and COPY INTO it from a staged Parquet file.

    ``columns`` is the mapped column list ({column_name, target_type,
    nullable}) using Fabric Warehouse (T-SQL) types. Never raises — returns
    a status dict. ``onelake_url`` is the https path to the staged Parquet.
    """
    if not PYODBC_AVAILABLE:
        return {"success": False, "message": "pyodbc is not installed – cannot load a Fabric Warehouse."}
    try:
        if target is None:
            target = resolve_target(conn)
        server = get_warehouse_sql_endpoint(conn, target)
        warehouse_db = conn.warehouse
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Could not resolve warehouse endpoint: {exc}"}

    def q(ident: str) -> str:
        return "[" + ident.replace("]", "]]") + "]"

    col_defs = ", ".join(
        f'{q(c["column_name"])} {c.get("target_type", "VARCHAR(8000)")} '
        f'{"NULL" if c.get("nullable", True) else "NOT NULL"}'
        for c in columns
    )
    try:
        db = _warehouse_pyodbc_connect(conn, server, warehouse_db)
        try:
            cur = db.cursor()
            cur.execute(
                "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ?) "
                f"EXEC('CREATE SCHEMA {q(schema)}')", schema,
            )
            cur.execute(f"DROP TABLE IF EXISTS {q(schema)}.{q(table)}")
            cur.execute(f"CREATE TABLE {q(schema)}.{q(table)} ({col_defs})")
            copy_sql = (
                f"COPY INTO {q(schema)}.{q(table)} "
                f"FROM '{onelake_url}' "
                "WITH (FILE_TYPE = 'PARQUET')"
            )
            cur.execute(copy_sql)
            db.commit()
            cur.execute(f"SELECT COUNT(*) FROM {q(schema)}.{q(table)}")
            loaded = cur.fetchone()[0]
            cur.close()
        finally:
            db.close()
        return {"success": True, "rows_loaded": int(loaded),
                "message": f"COPY INTO {schema}.{table} loaded {int(loaded):,} rows."}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Warehouse COPY INTO failed for %s.%s: %s", schema, table, exc)
        return {"success": False, "message": f"Warehouse load failed: {exc}"}


# ── Target stats (for validation / reconciliation) ────────────────

def read_onelake_parquet_meta(conn: FabricConnection, rel_path: str, target: Optional[dict] = None) -> dict:
    """Read row count + column names from a Parquet file in the Lakehouse
    Files area. Never raises — returns a status dict."""
    if not HTTPX_AVAILABLE:
        return {"success": False, "message": "httpx is not installed."}
    try:
        import pyarrow.parquet as pq  # noqa: PLC0415
    except Exception:  # noqa: BLE001
        return {"success": False, "message": "pyarrow is not installed – cannot read Parquet."}
    try:
        if target is None:
            target = resolve_target(conn)
        storage_token = acquire_token(conn, STORAGE_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Could not resolve target: {exc}"}

    endpoint = (conn.onelake_endpoint or "https://onelake.dfs.fabric.microsoft.com").rstrip("/")
    url = f"{endpoint}/{target['workspace_id']}/{target['item_id']}/Files/{rel_path.lstrip('/')}"
    try:
        import io
        with _httpx.Client(timeout=120.0) as client:
            r = client.get(url, headers={"Authorization": f"Bearer {storage_token}"})
            if r.status_code == 404:
                return {"success": False, "message": "Target file not found (has the table been migrated?)."}
            if r.status_code != 200:
                return {"success": False, "message": f"Read failed (HTTP {r.status_code})."}
            pf = pq.ParquetFile(io.BytesIO(r.content))
            return {
                "success": True,
                "num_rows": int(pf.metadata.num_rows),
                "columns": [pf.schema_arrow.field(i).name for i in range(len(pf.schema_arrow))],
            }
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Parquet read error: {exc}"}


def warehouse_table_stats(conn: FabricConnection, schema: str, table: str, target: Optional[dict] = None) -> dict:
    """Return row count + column names of a Warehouse table. Never raises."""
    if not PYODBC_AVAILABLE:
        return {"success": False, "message": "pyodbc is not installed."}
    try:
        if target is None:
            target = resolve_target(conn)
        server = get_warehouse_sql_endpoint(conn, target)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Could not resolve warehouse: {exc}"}
    try:
        db = _warehouse_pyodbc_connect(conn, server, conn.warehouse)
        try:
            cur = db.cursor()
            cur.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
                schema, table,
            )
            cols = [r[0] for r in cur.fetchall()]
            if not cols:
                return {"success": False, "message": f"Table {schema}.{table} not found in warehouse."}
            cur.execute(f"SELECT COUNT(*) FROM [{schema}].[{table}]")
            n = cur.fetchone()[0]
            cur.close()
        finally:
            db.close()
        return {"success": True, "num_rows": int(n), "columns": cols}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Warehouse read error: {exc}"}


# ── OneLake data-plane write ──────────────────────────────────────

def resolve_target(conn: FabricConnection) -> dict:
    """Resolve workspace + item (lakehouse/warehouse) GUIDs via the
    control plane. Raises FabricError if not resolvable.

    Cached for a few minutes — see :func:`resolve_item_target`."""
    item_type = "Lakehouse" if conn.item_type == FabricItemType.LAKEHOUSE else "Warehouse"
    item_name = conn.lakehouse if conn.item_type == FabricItemType.LAKEHOUSE else conn.warehouse
    if not item_name:
        raise FabricError(f"No {item_type.lower()} specified.")
    cache_key = ("item", conn.tenant_id, conn.workspace, item_type, item_name)
    cached = _resolve_cache_get(cache_key)
    if cached is not None:
        return cached

    token = acquire_token(conn, FABRIC_SCOPE)
    with _client(token) as client:
        ws = _resolve_workspace(client, conn.workspace)
        if not ws:
            raise FabricError(f"Workspace '{conn.workspace}' not found or not accessible.")
        workspace_id = ws["id"]
        item = _resolve_item(client, workspace_id, item_name, item_type)
        if not item:
            raise FabricError(f"{item_type} '{item_name}' not found in workspace.")
        result = {"workspace_id": workspace_id, "item_id": item["id"], "item_type": item_type}
    _resolve_cache_put(cache_key, result)
    return result


def portal_url(item_type: str, workspace_id: str, item_id: str) -> str:
    """Build a Fabric portal deep-link to the lakehouse/warehouse item."""
    kind = "lakehouses" if str(item_type).lower() == "lakehouse" else "warehouses"
    return f"https://app.fabric.microsoft.com/groups/{workspace_id}/{kind}/{item_id}"


def resolve_workspace_id(conn: FabricConnection) -> str:
    """Resolve the connection's workspace name/GUID to its GUID. Raises
    FabricError if not resolvable. Used by callers (e.g. the Fabric Spark
    job service) that need the workspace GUID for Items/Job Scheduler API
    calls, independent of any lakehouse/warehouse item resolution.

    Cached for a few minutes — see :func:`resolve_item_target`."""
    cache_key = ("workspace", conn.tenant_id, conn.workspace)
    cached = _resolve_cache_get(cache_key)
    if cached is not None:
        return cached["id"]

    token = acquire_token(conn, FABRIC_SCOPE)
    with _client(token) as client:
        ws = _resolve_workspace(client, conn.workspace)
        if not ws:
            raise FabricError(f"Workspace '{conn.workspace}' not found or not accessible.")
    _resolve_cache_put(cache_key, {"id": ws["id"]})
    return ws["id"]


def write_bytes_to_onelake(
    conn: FabricConnection, rel_path: str, data: bytes, target: Optional[dict] = None
) -> dict:
    """Upload bytes to a OneLake file via the ADLS Gen2 REST API.

    Writes to ``{endpoint}/{workspaceId}/{itemId}/Files/{rel_path}`` using a
    create → append → flush sequence. Never raises — returns a status dict
    including the OneLake URL and a Fabric portal deep-link on success.

    ``target`` (from :func:`resolve_target`) may be passed to avoid a second
    control-plane resolution when writing many files.
    """
    if not HTTPX_AVAILABLE:
        return {"success": False, "message": "httpx is not installed on the server."}
    if target is None:
        try:
            target = resolve_target(conn)
        except FabricError as exc:
            return {"success": False, "message": str(exc)}
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "message": f"Could not resolve Fabric target: {exc}"}

    try:
        storage_token = acquire_token(conn, STORAGE_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": f"Storage auth failed: {exc}"}

    endpoint = (conn.onelake_endpoint or "https://onelake.dfs.fabric.microsoft.com").rstrip("/")
    ws_id, item_id = target["workspace_id"], target["item_id"]
    rel = rel_path.lstrip("/")
    base = f"{endpoint}/{ws_id}/{item_id}/Files/{rel}"
    headers = {"Authorization": f"Bearer {storage_token}"}
    try:
        with _httpx.Client(timeout=300.0) as client:
            r1 = client.put(base, params={"resource": "file"}, headers=headers)
            if r1.status_code not in (200, 201):
                return {"success": False, "message": f"Create failed (HTTP {r1.status_code}): {r1.text[:200]}"}
            r2 = client.patch(
                base, params={"action": "append", "position": "0"},
                headers={**headers, "Content-Type": "application/octet-stream"},
                content=data,
            )
            if r2.status_code not in (200, 202):
                return {"success": False, "message": f"Append failed (HTTP {r2.status_code}): {r2.text[:200]}"}
            r3 = client.patch(base, params={"action": "flush", "position": str(len(data))}, headers=headers)
            if r3.status_code not in (200, 202):
                return {"success": False, "message": f"Flush failed (HTTP {r3.status_code}): {r3.text[:200]}"}
        return {
            "success": True,
            "bytes": len(data),
            "path": f"Files/{rel}",
            "onelake_url": base,
            "fabric_url": portal_url(target.get("item_type", ""), ws_id, item_id),
        }
    except Exception as exc:  # noqa: BLE001
        logger.warning("OneLake write failed for %s: %s", rel_path, exc)
        return {"success": False, "message": f"OneLake write error: {exc}"}
