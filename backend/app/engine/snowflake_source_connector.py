"""Snowflake-as-a-SOURCE connector and metadata discovery.

Distinct from ``snowflake_connector.py`` (Snowflake as the migration
*target*). This module treats a Snowflake account as a *source* to be
read from and migrated *out of* — used by the snowflake_to_fabric path.

Real connectivity uses ``snowflake-connector-python`` (already a
dependency). Every call degrades gracefully: if the driver is missing or
the connection fails, callers receive a clear error rather than a crash.
"""

from __future__ import annotations

import logging
from typing import Optional

from app.models.source_model import SourceConnection

logger = logging.getLogger(__name__)

try:  # pragma: no cover - import guard
    import snowflake.connector as _sf
    SNOWFLAKE_AVAILABLE = True
except Exception:  # noqa: BLE001
    _sf = None
    SNOWFLAKE_AVAILABLE = False


class SnowflakeSourceError(RuntimeError):
    """Raised when a Snowflake source operation cannot be performed."""


def _require_driver() -> None:
    if not SNOWFLAKE_AVAILABLE:
        raise SnowflakeSourceError(
            "snowflake-connector-python is not installed on the server."
        )


def get_snowflake_source_connection(conn: SourceConnection):
    """Open a Snowflake connection from a SourceConnection.

    For Snowflake sources the account lives in ``account`` (falling back
    to ``host`` for convenience), the login in ``username``/``password``,
    and optional ``warehouse``/``role``/``database``.
    """
    _require_driver()
    account = (conn.account or conn.host or "").strip()
    if not account:
        raise SnowflakeSourceError("Snowflake account identifier is required.")
    # Key Vault is the source of truth for the password (same as
    # source_connector.get_source_connection); conn.password from config.json
    # is only a fallback when Key Vault has no secret / isn't reachable.
    from app.services import keyvault_service
    password = keyvault_service.resolve_source_password(conn.client_id, "snowflake", conn.password)
    if not conn.username or not password:
        raise SnowflakeSourceError("Snowflake user and password are required.")

    return _sf.connect(
        account=account,
        user=conn.username,
        password=password,
        role=conn.role or None,
        warehouse=conn.warehouse or None,
        database=conn.database or None,
        schema=conn.snowflake_schema or None,
        login_timeout=15,
        network_timeout=20,
    )


def test_connection(conn: SourceConnection) -> dict:
    """Test connectivity to a Snowflake source. Never raises."""
    if not SNOWFLAKE_AVAILABLE:
        return {"success": False, "message": "snowflake-connector-python is not installed."}
    try:
        c = get_snowflake_source_connection(conn)
        cur = c.cursor()
        cur.execute("SELECT CURRENT_VERSION(), CURRENT_ACCOUNT(), CURRENT_ROLE()")
        row = cur.fetchone()
        cur.close()
        c.close()
        version = row[0] if row else "unknown"
        return {
            "success": True,
            "message": f"Connected – Snowflake v{version}",
            "server_version": version,
            "account": row[1] if row else "",
            "role": row[2] if row else "",
        }
    except SnowflakeSourceError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        if "Incorrect username or password" in msg:
            msg = "Incorrect username or password."
        elif "does not exist" in msg or "HTTP 403" in msg:
            msg = "Account not found — check the account identifier."
        logger.warning("Snowflake source connection test failed: %s", exc)
        return {"success": False, "message": f"Connection failed: {msg}"}


# ── Metadata discovery ────────────────────────────────────────────

def list_databases(conn: SourceConnection) -> list[str]:
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute("SHOW DATABASES")
        rows = cur.fetchall()
        # SHOW DATABASES → name is column index 1
        names = [r[1] for r in rows]
        cur.close()
        # Filter out Snowflake system databases
        system = {"SNOWFLAKE", "SNOWFLAKE_SAMPLE_DATA"}
        return [n for n in names if n and n.upper() not in system]
    finally:
        c.close()


def list_schemas(conn: SourceConnection, database: str) -> list[str]:
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute(
            f'SELECT SCHEMA_NAME FROM "{database}".INFORMATION_SCHEMA.SCHEMATA '
            "WHERE SCHEMA_NAME NOT IN ('INFORMATION_SCHEMA') ORDER BY SCHEMA_NAME"
        )
        rows = cur.fetchall()
        cur.close()
        return [r[0] for r in rows]
    finally:
        c.close()


def list_tables(conn: SourceConnection, database: str, schema: Optional[str] = None) -> list[dict]:
    """Return BASE TABLEs with row-count and column-count estimates.

    Uses a LEFT JOIN + GROUP BY (instead of a per-row correlated
    subquery) so the query stays fast even on databases with hundreds
    of tables — a correlated subquery re-scans COLUMNS once per table
    and can make discovery appear to hang on larger schemas.
    """
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        query = (
            f'SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.ROW_COUNT, '
            f'COUNT(col.COLUMN_NAME) AS COLUMN_COUNT '
            f'FROM "{database}".INFORMATION_SCHEMA.TABLES t '
            f'LEFT JOIN "{database}".INFORMATION_SCHEMA.COLUMNS col '
            f'  ON col.TABLE_SCHEMA = t.TABLE_SCHEMA AND col.TABLE_NAME = t.TABLE_NAME '
            f"WHERE t.TABLE_TYPE = 'BASE TABLE' "
        )
        params: tuple = ()
        if schema:
            query += "AND t.TABLE_SCHEMA = %s "
            params = (schema,)
        query += (
            "GROUP BY t.TABLE_SCHEMA, t.TABLE_NAME, t.ROW_COUNT "
            "ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME"
        )
        cur.execute(query, params)
        rows = cur.fetchall()
        cur.close()
        return [
            {
                "schema_name": r[0],
                "table_name": r[1],
                "row_count_estimate": int(r[2]) if r[2] is not None else 0,
                "column_count": int(r[3]) if r[3] is not None else 0,
                "object_type": "table",
            }
            for r in rows
        ]
    finally:
        c.close()


def list_views(conn: SourceConnection, database: str, schema: Optional[str] = None) -> list[dict]:
    """List user-created views, excluding the system INFORMATION_SCHEMA."""
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        query = (
            f'SELECT TABLE_SCHEMA, TABLE_NAME '
            f'FROM "{database}".INFORMATION_SCHEMA.VIEWS '
            f"WHERE TABLE_SCHEMA != 'INFORMATION_SCHEMA' "
        )
        params: tuple = ()
        if schema:
            query += "AND TABLE_SCHEMA = %s "
            params = (schema,)
        query += "ORDER BY TABLE_SCHEMA, TABLE_NAME"
        cur.execute(query, params)
        rows = cur.fetchall()
        cur.close()
        return [
            {"schema_name": r[0], "view_name": r[1], "object_type": "view"}
            for r in rows
        ]
    finally:
        c.close()


def _parse_signature(name: str, arguments: str) -> str:
    """SHOW PROCEDURES/FUNCTIONS 'arguments' column looks like
    'NAME(TYPE1, TYPE2) RETURN TYPE'. GET_DDL needs just 'NAME(TYPE1, TYPE2)'."""
    arguments = (arguments or "").strip()
    if not arguments:
        return f"{name}()"
    return arguments.split(" RETURN ")[0].strip() or f"{name}()"


def list_procedures(conn: SourceConnection, database: str, schema: Optional[str] = None) -> list[dict]:
    """List user-created stored procedures via SHOW PROCEDURES, excluding
    Snowflake built-in/system procedures (IS_BUILTIN='Y') and the
    INFORMATION_SCHEMA. Each row includes a 'signature'
    (e.g. 'MYPROC(NUMBER, VARCHAR)') needed by GET_DDL."""
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        scope = f'IN SCHEMA "{database}"."{schema}"' if schema else f'IN DATABASE "{database}"'
        cur.execute(f"SHOW PROCEDURES {scope}")
        cols = [d[0].upper() for d in cur.description]
        rows = cur.fetchall()
        cur.close()
        idx = {name: i for i, name in enumerate(cols)}
        out = []
        for r in rows:
            schema_name = r[idx["SCHEMA_NAME"]]
            if schema_name == "INFORMATION_SCHEMA":
                continue
            is_builtin = str(r[idx["IS_BUILTIN"]]).upper() if "IS_BUILTIN" in idx else "N"
            if is_builtin == "Y":
                continue
            name = r[idx["NAME"]]
            args = r[idx["ARGUMENTS"]] if "ARGUMENTS" in idx else ""
            out.append({
                "schema_name": schema_name,
                "name": name,
                "arguments": args,
                "signature": _parse_signature(name, args),
                "object_type": "procedure",
            })
        return out
    finally:
        c.close()


def list_functions(conn: SourceConnection, database: str, schema: Optional[str] = None) -> list[dict]:
    """List user-created functions via SHOW USER FUNCTIONS (already
    excludes Snowflake built-ins), also excluding INFORMATION_SCHEMA.
    Each row includes a 'signature' (e.g. 'MYFUNC(NUMBER)') needed by
    GET_DDL."""
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        scope = f'IN SCHEMA "{database}"."{schema}"' if schema else f'IN DATABASE "{database}"'
        cur.execute(f"SHOW USER FUNCTIONS {scope}")
        cols = [d[0].upper() for d in cur.description]
        rows = cur.fetchall()
        cur.close()
        idx = {name: i for i, name in enumerate(cols)}
        out = []
        for r in rows:
            schema_name = r[idx["SCHEMA_NAME"]]
            if schema_name == "INFORMATION_SCHEMA":
                continue
            is_builtin = str(r[idx["IS_BUILTIN"]]).upper() if "IS_BUILTIN" in idx else "N"
            if is_builtin == "Y":
                continue
            name = r[idx["NAME"]]
            args = r[idx["ARGUMENTS"]] if "ARGUMENTS" in idx else ""
            out.append({
                "schema_name": schema_name,
                "name": name,
                "arguments": args,
                "signature": _parse_signature(name, args),
                "object_type": "function",
            })
        return out
    finally:
        c.close()


def get_object_ddl(
    conn: SourceConnection, database: str, schema: str, object_type: str,
    name: str, signature: Optional[str] = None,
) -> str:
    """Fetch the CREATE DDL text for a view/procedure/function via GET_DDL.
    ``signature`` (e.g. 'MYPROC(NUMBER, VARCHAR)') is required for
    procedures/functions since Snowflake allows overloading by argument
    types; views/tables are looked up by name alone."""
    object_type = (object_type or "").strip().upper()
    if object_type not in ("VIEW", "PROCEDURE", "FUNCTION", "TABLE"):
        raise SnowflakeSourceError(f"Unsupported object type for GET_DDL: {object_type}")
    if object_type in ("PROCEDURE", "FUNCTION"):
        fq = f"{database}.{schema}.{signature or (name + '()')}"
    else:
        fq = f"{database}.{schema}.{name}"
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute(f"SELECT GET_DDL('{object_type}', %s)", (fq,))
        row = cur.fetchone()
        cur.close()
        return row[0] if row else ""
    finally:
        c.close()


def get_table_columns(conn: SourceConnection, database: str, schema: str, table: str) -> list[dict]:
    """Return column metadata for a Snowflake table/view."""
    c = get_snowflake_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute(
            f'SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, '
            f'NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE, ORDINAL_POSITION '
            f'FROM "{database}".INFORMATION_SCHEMA.COLUMNS '
            f'WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s '
            f'ORDER BY ORDINAL_POSITION',
            (schema, table),
        )
        rows = cur.fetchall()
        cur.close()
        return [
            {
                "column_name": r[0],
                "data_type": r[1],
                "max_length": r[2],
                "precision": r[3],
                "scale": r[4],
                "nullable": r[5] == "YES",
                "ordinal": r[6],
            }
            for r in rows
        ]
    finally:
        c.close()
