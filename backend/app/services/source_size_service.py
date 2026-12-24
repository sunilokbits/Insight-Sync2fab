"""Live table sizes for the cost estimator, read from the source's own catalog.

Only metadata is read (system views / INFORMATION_SCHEMA), never the table
data, so this is fast and cheap even on very large sources:

* SQL Server / Azure SQL / Synapse — ``sys.partitions`` rows and
  ``sys.allocation_units`` pages (heap or clustered index only, so
  non-clustered indexes are not counted as data).
* MySQL — ``information_schema.TABLES`` (``TABLE_ROWS`` is InnoDB's
  estimate; ``DATA_LENGTH``).
* Snowflake — ``INFORMATION_SCHEMA.TABLES`` ``ROW_COUNT`` / ``BYTES``
  (cloud-services metadata).
"""

from __future__ import annotations

import logging
import time

from app.models.source_model import SourceConnection, SourceType

logger = logging.getLogger(__name__)

_MSSQL_SQL = (
    "SELECT s.name, t.name, SUM(p.rows), SUM(a.data_pages) * 8192.0, SUM(a.total_pages) * 8192.0 "
    "FROM sys.tables t "
    "JOIN sys.schemas s ON t.schema_id = s.schema_id "
    "JOIN sys.partitions p ON t.object_id = p.object_id AND p.index_id IN (0, 1) "
    "JOIN sys.allocation_units a ON p.partition_id = a.container_id "
    "WHERE t.is_ms_shipped = 0 "
    "GROUP BY s.name, t.name"
)
# Synapse dedicated pools have no is_ms_shipped filterable the same way on every version.
_SYNAPSE_SQL = (
    "SELECT s.name, t.name, SUM(p.rows), SUM(a.data_pages) * 8192.0, SUM(a.total_pages) * 8192.0 "
    "FROM sys.tables t "
    "JOIN sys.schemas s ON t.schema_id = s.schema_id "
    "JOIN sys.partitions p ON t.object_id = p.object_id AND p.index_id IN (0, 1) "
    "JOIN sys.allocation_units a ON p.partition_id = a.container_id "
    "WHERE s.name <> 'sys' "
    "GROUP BY s.name, t.name"
)
_MYSQL_SQL = (
    "SELECT TABLE_SCHEMA, TABLE_NAME, COALESCE(TABLE_ROWS, 0), COALESCE(DATA_LENGTH, 0), "
    "COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0) "
    "FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = DATABASE()"
)

METHOD = {
    SourceType.SQL_SERVER: "sys.partitions + sys.allocation_units (metadata only, no table scan)",
    SourceType.AZURE_SQL: "sys.partitions + sys.allocation_units (metadata only, no table scan)",
    SourceType.AZURE_SYNAPSE: "sys.partitions + sys.allocation_units (metadata only, no table scan)",
    SourceType.MYSQL: "information_schema.TABLES (InnoDB row estimate, no table scan)",
    SourceType.SNOWFLAKE: "INFORMATION_SCHEMA.TABLES ROW_COUNT / BYTES (metadata only)",
}


def _sf_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _rows(raw) -> list[dict]:
    out = []
    for sch, tbl, rows, data_bytes, total_bytes in raw:
        if not tbl:
            continue
        out.append({
            "schema": str(sch or ""), "table": str(tbl),
            "rows": int(rows or 0),
            "size_gb": round(float(data_bytes or 0) / 1024 ** 3, 4),
            "allocated_gb": round(float(total_bytes or 0) / 1024 ** 3, 4),
        })
    return out


def table_stats(conn: SourceConnection) -> dict:
    """Rows and size for every base table the source login can see.

    Raises on connection or permission failures; the caller turns that into
    a note so the estimator still works with whatever else it knows."""
    started = time.monotonic()
    st = conn.source_type
    if st == SourceType.SNOWFLAKE:
        from app.engine import snowflake_source_connector as sfsrc  # noqa: PLC0415
        db = (conn.database or "").strip()
        if not db:
            raise ValueError("The Snowflake source has no database set.")
        c = sfsrc.get_snowflake_source_connection(conn)
        try:
            cur = c.cursor()
            cur.execute(
                f"SELECT TABLE_SCHEMA, TABLE_NAME, COALESCE(ROW_COUNT, 0), COALESCE(BYTES, 0), COALESCE(BYTES, 0) "
                f"FROM {_sf_ident(db)}.INFORMATION_SCHEMA.TABLES "
                f"WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA <> 'INFORMATION_SCHEMA'"
            )
            tables = _rows(cur.fetchall())
            cur.close()
        finally:
            c.close()
    elif st == SourceType.AZURE_SYNAPSE:
        from app.engine import synapse_source_connector as synsrc  # noqa: PLC0415
        c = synsrc.get_synapse_source_connection(conn)
        try:
            cur = c.cursor()
            cur.execute(_SYNAPSE_SQL)
            tables = _rows(cur.fetchall())
            cur.close()
        finally:
            c.close()
    elif st in (SourceType.SQL_SERVER, SourceType.AZURE_SQL, SourceType.MYSQL):
        from sqlalchemy import text  # noqa: PLC0415
        from app.engine.source_connector import get_source_connection  # noqa: PLC0415
        engine = get_source_connection(conn)
        try:
            with engine.connect() as cx:
                tables = _rows(cx.execute(text(_MYSQL_SQL if st == SourceType.MYSQL else _MSSQL_SQL)).fetchall())
        finally:
            engine.dispose()
    else:
        raise ValueError(f"Size lookup is not supported for source type '{st}'.")
    return {"tables": tables, "method": METHOD.get(st, "catalog metadata"),
            "elapsed_sec": round(time.monotonic() - started, 2)}
