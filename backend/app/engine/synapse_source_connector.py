"""Azure Synapse Analytics-as-a-SOURCE connector and metadata discovery.

Used by the synapse_to_fabric path. Synapse (dedicated or serverless SQL
pools) speaks T-SQL over the standard SQL Server wire protocol, so this
reuses the same ODBC driver detection as ``engine/source_connector.py``
but exposes the SAME function shapes as ``snowflake_source_connector.py``
(test_connection, list_databases, list_schemas, list_tables, list_views,
get_table_columns) so downstream services can treat either source
uniformly.

Real connectivity uses ``pyodbc`` (already a dependency). Every call
degrades gracefully: if the driver is missing or the connection fails,
callers receive a clear error rather than a crash.
"""

from __future__ import annotations

import logging
from typing import Optional

from app.engine.source_connector import _detect_odbc_driver
from app.models.source_model import SourceConnection

logger = logging.getLogger(__name__)

try:  # pragma: no cover - import guard
    import pyodbc as _pyodbc
    PYODBC_AVAILABLE = True
except Exception:  # noqa: BLE001
    _pyodbc = None
    PYODBC_AVAILABLE = False


class SynapseSourceError(RuntimeError):
    """Raised when a Synapse source operation cannot be performed."""


def _require_driver() -> None:
    if not PYODBC_AVAILABLE:
        raise SynapseSourceError("pyodbc is not installed on the server.")


def get_synapse_source_connection(conn: SourceConnection):
    """Open a pyodbc connection to an Azure Synapse SQL pool."""
    _require_driver()
    if not conn.host:
        raise SynapseSourceError("Synapse SQL endpoint (host) is required, e.g. "
                                 "yourworkspace.sql.azuresynapse.net")
    # Key Vault first, config.json password only as a fallback. This
    # connector also serves Azure SQL / SQL Server sources, so look up the
    # secret for the connection's own type (source-Azuresql-password, ...).
    from app.services import keyvault_service
    src_type = getattr(conn.source_type, "value", conn.source_type) or "azure_synapse"
    password = keyvault_service.resolve_source_password(conn.client_id, src_type, conn.password)
    if not conn.username or not password:
        raise SynapseSourceError("Synapse user and password are required.")

    driver = (conn.extra_params or {}).get("driver", _detect_odbc_driver().replace("+", " "))
    database = conn.database or "master"
    connstr = (
        f"Driver={{{driver}}};Server={conn.host},{conn.port or 1433};Database={database};"
        f"UID={conn.username};PWD={password};"
        f"Encrypt={'yes' if conn.use_ssl or True else 'no'};TrustServerCertificate=no;"
        "Connection Timeout=20;"
    )
    return _pyodbc.connect(connstr, timeout=20)


def test_connection(conn: SourceConnection) -> dict:
    """Test connectivity to a Synapse SQL pool. Never raises."""
    if not PYODBC_AVAILABLE:
        return {"success": False, "message": "pyodbc is not installed."}
    try:
        c = get_synapse_source_connection(conn)
        cur = c.cursor()
        cur.execute("SELECT @@VERSION, DB_NAME()")
        row = cur.fetchone()
        cur.close()
        c.close()
        version = (row[0].split("\n")[0] if row and row[0] else "unknown")
        return {
            "success": True,
            "message": f"Connected – {version}",
            "server_version": version,
            "database": row[1] if row else "",
        }
    except SynapseSourceError as exc:
        return {"success": False, "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        if "Login failed" in msg:
            msg = "Login failed — check username/password."
        elif "server was not found" in msg or "network-related" in msg:
            msg = "Could not reach the Synapse SQL endpoint — check the host/port."
        logger.warning("Synapse source connection test failed: %s", exc)
        return {"success": False, "message": f"Connection failed: {msg}"}


# ── Metadata discovery ────────────────────────────────────────────
# A SourceConnection is already scoped to one database (like Azure SQL),
# so the "database" argument in list_schemas/list_tables/list_views is
# accepted for interface parity with the Snowflake connector but the
# actual connection is always to ``conn.database``.

def list_databases(conn: SourceConnection) -> list[str]:
    """Return the connected database (and any sibling DBs visible on a
    serverless pool's logical server, if permitted)."""
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        try:
            cur.execute("SELECT name FROM sys.databases WHERE database_id > 4 ORDER BY name")
            names = [r[0] for r in cur.fetchall()]
        except Exception:  # noqa: BLE001 - dedicated pools may restrict this
            names = []
        cur.close()
        if conn.database and conn.database not in names:
            names.insert(0, conn.database)
        return names or ([conn.database] if conn.database else [])
    finally:
        c.close()


def list_schemas(conn: SourceConnection, database: Optional[str] = None) -> list[str]:
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute(
            "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA "
            "WHERE SCHEMA_NAME NOT IN ('INFORMATION_SCHEMA','sys','guest',"
            # SQL Server's fixed database-role schemas never hold user tables.
            "'db_owner','db_accessadmin','db_securityadmin','db_ddladmin','db_backupoperator',"
            "'db_datareader','db_datawriter','db_denydatareader','db_denydatawriter') "
            "ORDER BY SCHEMA_NAME"
        )
        rows = cur.fetchall()
        cur.close()
        return [r[0] for r in rows]
    finally:
        c.close()


def list_tables(conn: SourceConnection, database: Optional[str] = None, schema: Optional[str] = None) -> list[dict]:
    """Return BASE TABLEs with row-count and column-count estimates."""
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        query = (
            "SELECT s.name AS SCHEMA_NAME, t.name AS TABLE_NAME, "
            "SUM(p.rows) AS ROW_COUNT, "
            "(SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS col "
            " WHERE col.TABLE_SCHEMA = s.name AND col.TABLE_NAME = t.name) AS COLUMN_COUNT "
            "FROM sys.tables t "
            "JOIN sys.schemas s ON t.schema_id = s.schema_id "
            "JOIN sys.partitions p ON t.object_id = p.object_id AND p.index_id IN (0, 1) "
        )
        params: tuple = ()
        if schema:
            query += "WHERE s.name = ? "
            params = (schema,)
        query += "GROUP BY s.name, t.name ORDER BY s.name, t.name"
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


def list_views(conn: SourceConnection, database: Optional[str] = None, schema: Optional[str] = None) -> list[dict]:
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        # Azure SQL lists system views such as sys.database_firewall_rules here.
        query = ("SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.VIEWS "
                 "WHERE TABLE_SCHEMA NOT IN ('sys','INFORMATION_SCHEMA') ")
        params: tuple = ()
        if schema:
            query += "AND TABLE_SCHEMA = ? "
            params = (schema,)
        query += "ORDER BY TABLE_SCHEMA, TABLE_NAME"
        cur.execute(query, params)
        rows = cur.fetchall()
        cur.close()
        return [{"schema_name": r[0], "view_name": r[1], "object_type": "view"} for r in rows]
    finally:
        c.close()


def _list_modules(conn: SourceConnection, type_codes: tuple, object_type: str,
                  schema: Optional[str]) -> list[dict]:
    """Programmable objects from sys.objects (same row shape as the Snowflake connector)."""
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        marks = ",".join("?" for _ in type_codes)
        query = (
            "SELECT s.name, o.name FROM sys.objects o "
            "JOIN sys.schemas s ON o.schema_id = s.schema_id "
            f"WHERE o.type IN ({marks}) AND o.is_ms_shipped = 0 "
        )
        params = list(type_codes)
        if schema:
            query += "AND s.name = ? "
            params.append(schema)
        query += "ORDER BY s.name, o.name"
        cur.execute(query, params)
        rows = cur.fetchall()
        cur.close()
        return [
            {"schema_name": r[0], "name": r[1], "arguments": "",
             "signature": r[1], "object_type": object_type}
            for r in rows
        ]
    finally:
        c.close()


def list_procedures(conn: SourceConnection, database: Optional[str] = None, schema: Optional[str] = None) -> list[dict]:
    return _list_modules(conn, ("P",), "procedure", schema)


def list_functions(conn: SourceConnection, database: Optional[str] = None, schema: Optional[str] = None) -> list[dict]:
    # FN scalar, IF inline table-valued, TF multi-statement table-valued.
    return _list_modules(conn, ("FN", "IF", "TF"), "function", schema)


def get_object_ddl(conn: SourceConnection, database: Optional[str], schema: str, object_type: str,
                   name: str, signature: Optional[str] = None) -> str:
    """CREATE text of a view / procedure / function (T-SQL has no overloading,
    so ``signature`` is ignored)."""
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute(
            "SELECT m.definition FROM sys.sql_modules m "
            "JOIN sys.objects o ON m.object_id = o.object_id "
            "JOIN sys.schemas s ON o.schema_id = s.schema_id "
            "WHERE s.name = ? AND o.name = ?",
            (schema, name),
        )
        row = cur.fetchone()
        cur.close()
        if not row or row[0] is None:
            raise SynapseSourceError(
                f"No definition found for {schema}.{name} (it may be encrypted, or you lack VIEW DEFINITION permission).")
        return row[0]
    finally:
        c.close()


def get_table_columns(conn: SourceConnection, database: Optional[str], schema: str, table: str) -> list[dict]:
    """Return column metadata for a Synapse table/view (Snowflake-shape-compatible)."""
    c = get_synapse_source_connection(conn)
    try:
        cur = c.cursor()
        cur.execute(
            "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, "
            "NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE, ORDINAL_POSITION "
            "FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? "
            "ORDER BY ORDINAL_POSITION",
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
