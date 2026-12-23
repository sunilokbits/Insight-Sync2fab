"""Analytics-source metadata discovery service.

Historically Snowflake-only (hence the module name, kept for backward
compatibility with existing API routes/URLs), this now generalizes to any
"cloud analytics source" feeding a Fabric destination — Snowflake OR
Azure Synapse Analytics — dispatching to the matching low-level connector
(``snowflake_source_connector`` / ``synapse_source_connector``) based on
the client's active ``source_type``. Both connectors expose the identical
function shapes (test_connection, list_databases, list_schemas,
list_tables, list_views, get_table_columns), so every method below is
source-agnostic.
"""

from __future__ import annotations

import logging
from typing import Optional

from app.engine import snowflake_source_connector as sfsrc
from app.engine import synapse_source_connector as synsrc
from app.models.source_model import SourceConnection, SourceType
from app.services.client_service import ClientService

logger = logging.getLogger(__name__)

_ANALYTICS_SOURCE_TYPES = (SourceType.SNOWFLAKE, SourceType.AZURE_SYNAPSE, SourceType.SQL_SERVER, SourceType.AZURE_SQL)
_CONNECTOR_BY_TYPE = {
    SourceType.SNOWFLAKE: sfsrc,
    SourceType.AZURE_SYNAPSE: synsrc,
    SourceType.SQL_SERVER: synsrc,
    SourceType.AZURE_SQL: synsrc,
}


class SnowflakeSourceService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()

    # ── Resolve the active analytics source connection + connector ──
    def _get_connection(self, client_id: str) -> SourceConnection:
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        # Prefer the source matching the client's active source_type,
        # else any configured Snowflake/Synapse source.
        src = next(
            (s for s in cfg.sources if s.connection.source_type == cfg.source_type
             and s.connection.source_type in _ANALYTICS_SOURCE_TYPES),
            None,
        ) or next(
            (s for s in cfg.sources if s.connection.source_type in _ANALYTICS_SOURCE_TYPES),
            None,
        )
        if not src:
            raise ValueError("No Snowflake, Azure Synapse, SQL Server or Azure SQL source connection configured for this client.")
        return src.connection

    def _connector(self, conn: SourceConnection):
        mod = _CONNECTOR_BY_TYPE.get(conn.source_type)
        if not mod:
            raise ValueError(f"Unsupported analytics source type: {conn.source_type}")
        return mod

    # ── Discovery ─────────────────────────────────────────
    def test_connection(self, client_id: str) -> dict:
        conn = self._get_connection(client_id)
        return self._connector(conn).test_connection(conn)

    def discover_databases(self, client_id: str) -> list[str]:
        conn = self._get_connection(client_id)
        # SQL-family connections are bound to one database (the connector
        # always queries conn.database), so listing siblings would only
        # offer choices that silently read the wrong database.
        if conn.source_type != SourceType.SNOWFLAKE and conn.database:
            return [conn.database]
        return self._connector(conn).list_databases(conn)

    def discover_schemas(self, client_id: str, database: str) -> list[str]:
        conn = self._get_connection(client_id)
        return self._connector(conn).list_schemas(conn, database)

    def discover_tables(self, client_id: str, database: str, schema: Optional[str] = None) -> list[dict]:
        conn = self._get_connection(client_id)
        return self._connector(conn).list_tables(conn, database, schema)

    def discover_views(self, client_id: str, database: str, schema: Optional[str] = None) -> list[dict]:
        conn = self._get_connection(client_id)
        return self._connector(conn).list_views(conn, database, schema)

    def discover_all(self, client_id: str, database: str, schema: Optional[str] = None) -> dict:
        """One-shot discovery of schemas, tables and views for a database."""
        conn = self._get_connection(client_id)
        connector = self._connector(conn)
        schemas = connector.list_schemas(conn, database)
        tables = connector.list_tables(conn, database, schema)
        views = connector.list_views(conn, database, schema)
        return {
            "database": database,
            "schemas": schemas,
            "tables": tables,
            "views": views,
            "counts": {
                "schemas": len(schemas),
                "tables": len(tables),
                "views": len(views),
            },
        }

    def get_columns(self, client_id: str, database: str, schema: str, table: str) -> list[dict]:
        conn = self._get_connection(client_id)
        return self._connector(conn).get_table_columns(conn, database, schema, table)
