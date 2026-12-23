"""Source database connection factory – supports SQL Server, Azure SQL, MySQL."""

from __future__ import annotations
import functools

from sqlalchemy import create_engine, Engine
from app.models.source_model import SourceConnection, SourceType


@functools.lru_cache(maxsize=1)
def _detect_odbc_driver() -> str:
    """Return the best available ODBC driver name (URL-encoded)."""
    try:
        import pyodbc
        available = pyodbc.drivers()
    except Exception:
        available = []
    # Prefer 18 over 17
    for ver in ("18", "17"):
        name = f"ODBC Driver {ver} for SQL Server"
        if name in available:
            return name.replace(" ", "+")
    return "ODBC+Driver+18+for+SQL+Server"


def get_source_connection(conn: SourceConnection) -> Engine:
    """Build a SQLAlchemy engine from a SourceConnection config."""
    # Key Vault is the source of truth for the password when a matching secret
    # exists there; falls back to conn.password (config.json) otherwise, so
    # clients without Key Vault configured keep working unchanged.
    from app.services import keyvault_service
    password = keyvault_service.resolve_source_password(conn.client_id, conn.source_type.value, conn.password)

    if conn.source_type in (SourceType.SQL_SERVER, SourceType.AZURE_SQL, SourceType.AZURE_SYNAPSE):
        driver = conn.extra_params.get("driver", _detect_odbc_driver())
        url = (
            f"mssql+pyodbc://{conn.username}:{password}"
            f"@{conn.host}:{conn.port}/{conn.database}"
            f"?driver={driver}"
        )
    elif conn.source_type == SourceType.MYSQL:
        url = (
            f"mysql+pymysql://{conn.username}:{password}"
            f"@{conn.host}:{conn.port}/{conn.database}"
        )
    else:
        raise ValueError(f"Unsupported source type: {conn.source_type}")

    return create_engine(url, pool_pre_ping=True, pool_size=5)
