"""Settings Cart API – Snowflake environment configuration & auto-deploy."""

from __future__ import annotations

import logging
from pydantic import BaseModel
from typing import Optional, List
from fastapi import APIRouter, HTTPException
import snowflake.connector
from app.models.settings_model import SnowflakeEnvironmentConfig, SettingsResponse
from app.models.source_model import SourceConnection, SourceConfig, ConnectionTestResult, SchemaDiscoveryResult
from app.models.destination_model import FabricConnection, FabricItemType
from app.services.settings_service import SettingsService
from app.services.client_service import ClientService
from app.services.connection_config_service import (
    ConnectionConfigService,
    SourceConnectionConfig,
    DestinationConnectionConfig,
    KeyVaultSaveRequest,
    ClientConnectionConfig,
)
from app.services import keyvault_service
from app.engine.source_connector import get_source_connection
from app.api import _secrets

logger = logging.getLogger(__name__)

router = APIRouter()
_svc = SettingsService()


class TestConnectionRequest(BaseModel):
    """Inline connection-test payload — no need to save first."""
    account: str
    user: str
    password: str
    client_id: Optional[str] = "default"  # used when password is the saved-password mask
    role: Optional[str] = "SYSADMIN"
    warehouse: Optional[str] = None
    database: Optional[str] = None


@router.get("/{client_id}", response_model=SnowflakeEnvironmentConfig)
def get_settings(client_id: str):
    settings = _svc.get_settings(client_id)
    if not settings:
        raise HTTPException(404, "Settings not found for client")
    return _secrets.redact_snowflake_env(settings)


@router.put("/{client_id}", response_model=SnowflakeEnvironmentConfig)
def save_settings(client_id: str, config: SnowflakeEnvironmentConfig):
    # A blank password means "unchanged" — the browser never receives it.
    _secrets.keep_snowflake_password(config, _svc.get_settings(client_id))
    return _secrets.redact_snowflake_env(_svc.save_settings(client_id, config))


@router.post("/{client_id}/deploy", response_model=SettingsResponse)
def deploy_infrastructure(client_id: str):
    """Auto-deploy Snowflake warehouses, roles, schemas, stages per config."""
    result = _svc.deploy_infrastructure(client_id)
    if not result:
        raise HTTPException(400, "Deployment failed – check settings")
    return result


@router.post("/{client_id}/validate-connection")
def validate_snowflake_connection(client_id: str):
    ok, msg = _svc.validate_connection(client_id)
    return {"success": ok, "message": msg}


@router.post("/test-connection")
def test_connection_direct(req: TestConnectionRequest):
    """Test Snowflake connection using the form values directly —
    validates account, user, password, role in real-time before saving."""

    password = req.password
    if password == _secrets.PASSWORD_MASK:
        # The form shows the saved password masked — test with the stored one.
        saved = _svc.get_settings(req.client_id or "default")
        password = saved.password if saved else ""

    if not req.account or not req.user or not password:
        return {"success": False, "message": "Account, User and Password are required."}

    try:
        conn = snowflake.connector.connect(
            account=req.account,
            user=req.user,
            password=password,
            role=req.role or None,
            warehouse=req.warehouse or None,
            database=req.database or None,
            login_timeout=15,
            network_timeout=20,
        )
        cur = conn.cursor()
        cur.execute("SELECT CURRENT_VERSION(), CURRENT_ACCOUNT(), CURRENT_ROLE()")
        row = cur.fetchone()
        version = row[0] if row else "unknown"
        acct = row[1] if row else ""
        current_role = row[2] if row else ""
        cur.close()
        conn.close()
        return {
            "success": True,
            "message": f"Connected – Snowflake v{version}",
            "details": {
                "version": version,
                "account": acct,
                "role": current_role,
            },
        }
    except snowflake.connector.errors.DatabaseError as exc:
        logger.warning("Snowflake connection test failed: %s", exc)
        msg = str(exc)
        # Make common errors user-friendly
        if "Incorrect username or password" in msg:
            return {"success": False, "message": "Incorrect username or password."}
        if "This account name does not exist" in msg or "HTTP 403" in msg:
            return {"success": False, "message": "Account not found — check your Account Identifier."}
        if "Could not connect" in msg or "Failed to connect" in msg:
            return {"success": False, "message": "Could not connect to Snowflake. Check your network and account identifier."}
        return {"success": False, "message": f"Connection failed: {msg}"}
    except Exception as exc:
        logger.exception("Unexpected error during Snowflake connection test")
        return {"success": False, "message": f"Connection failed: {exc}"}


# ── Source Database Connection management (moved from source cart) ────────────
_client_svc = ClientService()


@router.get("/{client_id}/sources", response_model=List[SourceConfig])
def list_sources(client_id: str):
    """Return all source connections for a client."""
    cfg = _client_svc.get_client(client_id)
    if not cfg:
        return []
    return _secrets.redact_sources(cfg.sources)


@router.post("/{client_id}/source")
def save_source_connection(client_id: str, conn: SourceConnection):
    """Create or update a source connection entry."""
    cfg = _client_svc.get_client(client_id)
    if not cfg:
        raise HTTPException(404, "Client not found")
    # Upsert – match by source_id
    existing_idx = next(
        (i for i, s in enumerate(cfg.sources) if s.connection.source_id == conn.source_id),
        None,
    )
    # A blank or masked password means "unchanged" — the browser never receives it.
    _secrets.keep_source_password(conn, cfg.sources[existing_idx].connection if existing_idx is not None else None)
    sc = SourceConfig(connection=conn, selected_tables=[])
    if existing_idx is not None:
        sc.selected_tables = cfg.sources[existing_idx].selected_tables
        cfg.sources[existing_idx] = sc
    else:
        cfg.sources.append(sc)
    # Keep the client's active source type in step with the source just saved,
    # so Assessment / Migration / Dashboard pick this source, not a stale one.
    cfg.source_type = getattr(conn.source_type, "value", conn.source_type)
    _client_svc.update_client(client_id, cfg)
    return {"success": True, "source_id": conn.source_id}


@router.post("/{client_id}/source/{source_id}/test", response_model=ConnectionTestResult)
def test_source_connection(client_id: str, source_id: str):
    """Test connectivity to a saved source database."""
    cfg = _client_svc.get_client(client_id)
    if not cfg:
        raise HTTPException(404, "Client not found")
    src = next((s for s in cfg.sources if s.connection.source_id == source_id), None)
    if not src:
        raise HTTPException(404, f"Source '{source_id}' not found")
    conn = src.connection
    try:
        engine = get_source_connection(conn)
        with engine.connect() as db:
            row = db.execute(__import__("sqlalchemy").text("SELECT @@VERSION")).fetchone()
            version = (row[0].split("\n")[0] if row else "unknown")
        engine.dispose()
        return ConnectionTestResult(
            source_id=source_id, success=True,
            message=f"Connected – {conn.database}@{conn.host}",
            server_version=version,
        )
    except Exception as exc:
        logger.warning("Source connection test failed for %s: %s", source_id, exc)
        return ConnectionTestResult(
            source_id=source_id, success=False,
            message=str(exc),
        )


@router.get("/{client_id}/source/{source_id}/discover", response_model=SchemaDiscoveryResult)
def discover_source_schema(client_id: str, source_id: str):
    """Discover schemas and tables from a source database."""
    from sqlalchemy import text

    cfg = _client_svc.get_client(client_id)
    if not cfg:
        raise HTTPException(404, "Client not found")
    src = next((s for s in cfg.sources if s.connection.source_id == source_id), None)
    if not src:
        raise HTTPException(404, f"Source '{source_id}' not found")
    conn = src.connection
    try:
        engine = get_source_connection(conn)
        with engine.connect() as db:
            rows = db.execute(text(
                "SELECT s.name AS schema_name, t.name AS table_name, "
                "p.rows AS row_count_estimate, "
                "(SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS c "
                " WHERE c.TABLE_SCHEMA = s.name AND c.TABLE_NAME = t.name) AS column_count "
                "FROM sys.tables t "
                "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                "JOIN sys.partitions p ON t.object_id = p.object_id AND p.index_id IN (0, 1) "
                "ORDER BY s.name, t.name"
            )).fetchall()
            schemas = sorted({r[0] for r in rows})
            tables = [
                {"schema_name": r[0], "table_name": r[1],
                 "row_count_estimate": r[2], "column_count": r[3]}
                for r in rows
            ]
        engine.dispose()
        return SchemaDiscoveryResult(source_id=source_id, schemas=schemas, tables=tables)
    except Exception as exc:
        logger.warning("Schema discovery failed for %s: %s", source_id, exc)
        raise HTTPException(500, f"Discovery failed: {exc}")


@router.get("/{client_id}/configured-tables")
def get_configured_tables(client_id: str):
    """Return tables already migrated, aggregated from LH_Control (Fabric)
    MOVEMENT_RUN_HISTORY only. Used by Job Configuration to mark tables as
    'Configured'. Fabric-only by design — this never opens a connection to
    the source system (Snowflake/Synapse/SQL Server) just to answer a UI
    status question."""
    from app.services.control_store import ControlStore

    configured = ControlStore(_client_svc).configured_tables(client_id)
    return {"configured_tables": configured}


# ── Key Vault-backed connection config (Test Connection) ──────────
# config.json stores ONLY non-sensitive fields. Passwords / client
# secrets are fetched from Azure Key Vault (kv-dbxmigrator-west3) at the
# moment Test Connection runs and are never written to disk or returned
# to the client.
_conn_cfg_svc = ConnectionConfigService()


@router.get("/{client_id}/connection-config")
def get_connection_config(client_id: str):
    """Return the stored non-sensitive source/destination config (for form prefill)."""
    return _conn_cfg_svc.get(client_id)


@router.put("/{client_id}/connection-config/source")
def save_connection_config_source(client_id: str, cfg: SourceConnectionConfig):
    """Save non-sensitive source fields only (no password)."""
    return _conn_cfg_svc.save_source(client_id, cfg)


@router.put("/{client_id}/connection-config/destination")
def save_connection_config_destination(client_id: str, cfg: DestinationConnectionConfig):
    """Save non-sensitive destination fields only (no client secret)."""
    return _conn_cfg_svc.save_destination(client_id, cfg)


@router.put("/{client_id}/connection-config/keyvault")
def save_connection_config_keyvault(client_id: str, cfg: KeyVaultSaveRequest):
    """Save this client's Key Vault name + secret-name overrides (names only,
    never secret values). The overrides apply only to the source/destination
    type selected when saving, so they can't leak onto other types."""
    return _conn_cfg_svc.save_keyvault(client_id, cfg)


def _resolve_keyvault(cfg: ClientConnectionConfig, source_type: str = "", destination_type: str = ""):
    """Extract this client's vault_name/vault_url and the secret name
    overrides for the given source/destination types, if any were saved.
    Falls back to platform defaults when the client has no override."""
    kv = cfg.keyvault
    if not kv:
        return None, None, None, None
    return (
        kv.vault_name,
        kv.vault_url,
        keyvault_service.source_secret_override(kv, source_type) if source_type else None,
        keyvault_service.destination_secret_override(kv, destination_type) if destination_type else None,
    )


def _saved_source_password(client_id: str, source_type: str) -> str | None:
    """Password previously saved on the Settings page for this source type —
    the same fallback ``keyvault_service.resolve_source_password`` gives the
    rest of the app when Key Vault is unreachable (e.g. local runs)."""
    cfg = _client_svc.get_client(client_id)
    for src in (cfg.sources if cfg else None) or []:
        st = getattr(src.connection.source_type, "value", src.connection.source_type)
        if st == source_type and src.connection.password:
            return src.connection.password
    return None


@router.post("/{client_id}/connection-config/source/test")
def test_connection_config_source(client_id: str, cfg: SourceConnectionConfig):
    """Save non-sensitive source config, fetch the matching password from
    Key Vault, and attempt a real connection. The secret is only held in
    memory for this request and is never logged or returned."""
    _conn_cfg_svc.save_source(client_id, cfg)

    source_type = cfg.source_type
    if source_type not in ("azure_sql", "sql_server", "snowflake", "azure_synapse"):
        return {"success": False, "message": f"Unsupported source type '{source_type}'."}

    vault_name, vault_url, source_secret_override, _ = _resolve_keyvault(
        _conn_cfg_svc.get(client_id), source_type=source_type)
    try:
        password = keyvault_service.get_source_secret(
            source_type,
            vault_name=vault_name,
            vault_url=vault_url,
            secret_name_override=source_secret_override,
        )
    except keyvault_service.KeyVaultError as exc:
        logger.warning("Key Vault lookup failed for source test (%s)", type(exc).__name__)
        password = _saved_source_password(client_id, source_type)
        if not password:
            return {"success": False, "message": f"Could not retrieve credentials from Key Vault: {exc}"}

    conn = SourceConnection(
        client_id=client_id,
        source_id=f"{client_id}-test",
        source_type=source_type,
        host=cfg.host,
        port=cfg.port or 1433,
        database=cfg.database,
        username=cfg.username,
        password=password,
        use_ssl=cfg.use_ssl,
        account=cfg.account,
        warehouse=cfg.warehouse,
        role=cfg.role,
        snowflake_schema=cfg.snowflake_schema,
    )

    try:
        if source_type == "snowflake":
            from app.engine import snowflake_source_connector
            return snowflake_source_connector.test_connection(conn)
        if source_type == "azure_synapse":
            from app.engine import synapse_source_connector
            return synapse_source_connector.test_connection(conn)
        # azure_sql / sql_server
        engine = get_source_connection(conn)
        with engine.connect() as db:
            from sqlalchemy import text
            row = db.execute(text("SELECT @@VERSION")).fetchone()
            version = (row[0].split("\n")[0] if row else "unknown")
        engine.dispose()
        return {"success": True, "message": f"Connected – {cfg.database}@{cfg.host}", "server_version": version}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Source connection test failed for client %s (%s)", client_id, type(exc).__name__)
        return {"success": False, "message": f"Connection failed: {exc}"}
    finally:
        del password


@router.post("/{client_id}/connection-config/destination/test")
def test_connection_config_destination(client_id: str, cfg: DestinationConnectionConfig):
    """Save non-sensitive destination config, fetch the Fabric service
    principal secret from Key Vault, and test the connection in memory."""
    _conn_cfg_svc.save_destination(client_id, cfg)

    if cfg.destination_type != "fabric":
        return {"success": False, "message": f"Unsupported destination type '{cfg.destination_type}'."}

    vault_name, vault_url, _, dest_secret_override = _resolve_keyvault(
        _conn_cfg_svc.get(client_id), destination_type="fabric")
    try:
        secret = keyvault_service.get_destination_secret(
            "fabric",
            vault_name=vault_name,
            vault_url=vault_url,
            secret_name_override=dest_secret_override,
        )
    except keyvault_service.KeyVaultError as exc:
        logger.warning("Key Vault lookup failed for destination test (%s)", type(exc).__name__)
        return {"success": False, "message": f"Could not retrieve credentials from Key Vault: {exc}"}

    from app.services.fabric_service import FabricService

    conn = FabricConnection(
        client_id=client_id,
        workspace=cfg.workspace,
        item_type=FabricItemType(cfg.item_type) if cfg.item_type else FabricItemType.LAKEHOUSE,
        lakehouse=cfg.lakehouse,
        warehouse=cfg.warehouse,
        target_schema=cfg.target_schema or "dbo",
        tenant_id=cfg.tenant_id,
        aad_client_id=cfg.aad_client_id,
        aad_client_secret=secret,
        onelake_endpoint=cfg.onelake_endpoint or "https://onelake.dfs.fabric.microsoft.com",
    )
    try:
        return FabricService().test_connection(client_id, override=conn)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Fabric connection test failed for client %s (%s)", client_id, type(exc).__name__)
        return {"success": False, "message": f"Connection failed: {exc}"}
    finally:
        del secret


@router.post("/{client_id}/connection-config/destination/validate")
def validate_connection_config_destination(client_id: str, cfg: DestinationConnectionConfig):
    """Save non-sensitive destination config, fetch the Fabric secret from
    Key Vault, and run the full workspace/lakehouse/permission validation."""
    _conn_cfg_svc.save_destination(client_id, cfg)

    if cfg.destination_type != "fabric":
        return {"success": False, "message": f"Unsupported destination type '{cfg.destination_type}'."}

    vault_name, vault_url, _, dest_secret_override = _resolve_keyvault(
        _conn_cfg_svc.get(client_id), destination_type="fabric")
    try:
        secret = keyvault_service.get_destination_secret(
            "fabric",
            vault_name=vault_name,
            vault_url=vault_url,
            secret_name_override=dest_secret_override,
        )
    except keyvault_service.KeyVaultError as exc:
        logger.warning("Key Vault lookup failed for destination validate (%s)", type(exc).__name__)
        return {"success": False, "message": f"Could not retrieve credentials from Key Vault: {exc}"}

    from app.services.fabric_service import FabricService

    conn = FabricConnection(
        client_id=client_id,
        workspace=cfg.workspace,
        item_type=FabricItemType(cfg.item_type) if cfg.item_type else FabricItemType.LAKEHOUSE,
        lakehouse=cfg.lakehouse,
        warehouse=cfg.warehouse,
        target_schema=cfg.target_schema or "dbo",
        tenant_id=cfg.tenant_id,
        aad_client_id=cfg.aad_client_id,
        aad_client_secret=secret,
        onelake_endpoint=cfg.onelake_endpoint or "https://onelake.dfs.fabric.microsoft.com",
    )
    try:
        return FabricService().validate(client_id, override=conn)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Fabric validation failed for client %s (%s)", client_id, type(exc).__name__)
        return {"success": False, "message": f"Validation failed: {exc}"}
    finally:
        del secret


# ── ChatBot Config: real Fabric Data Agent ("FabricBridge") ────────────
# UI-editable overrides for FABRIC_DATA_AGENT_* env vars. Non-secret only —
# no credentials are ever stored here.
from app.services.chatbot_config_service import ChatbotConfigService, FabricDataAgentConfig

_chatbot_cfg_svc = ChatbotConfigService()


@router.get("/{client_id}/chatbot-config/fabric-data-agent")
def get_chatbot_config_fabric_data_agent(client_id: str):
    """Return the saved (UI-set) override plus the resolved effective
    config (after falling back to env vars), so the Settings UI can show
    both what's explicitly saved and what's actually in effect."""
    from app.services.fabric_data_agent_client import FabricDataAgentClient

    stored = _chatbot_cfg_svc.get(client_id).fabric_data_agent or FabricDataAgentConfig()
    resolved = FabricDataAgentClient(config_service=_chatbot_cfg_svc)._resolve(client_id)
    return {
        "stored": stored.model_dump(),
        "effective": {
            "enabled": resolved.enabled,
            "workspace_id": resolved.workspace_id,
            "agent_id": resolved.agent_id,
            "timeout_seconds": resolved.timeout_seconds,
        },
    }


@router.put("/{client_id}/chatbot-config/fabric-data-agent")
def save_chatbot_config_fabric_data_agent(client_id: str, cfg: FabricDataAgentConfig):
    """Persist a UI-set override for the real Fabric Data Agent
    (FabricBridge) config. Leave a field ``null`` to keep falling back to
    its FABRIC_DATA_AGENT_* environment variable."""
    saved = _chatbot_cfg_svc.save_fabric_data_agent(client_id, cfg)
    return saved.model_dump()


# ── PII patterns for column-name–based detection ──────────
_PII_PATTERNS: dict[str, str] = {
    "ssn": "Social Security Number", "social_security": "Social Security Number",
    "sin": "Social Insurance Number",
    "tax_id": "Tax ID", "taxid": "Tax ID", "tin": "Tax ID",
    "passport": "Passport Number", "passport_no": "Passport Number",
    "driver_license": "Driver License", "dl_number": "Driver License",
    "national_id": "National ID", "aadhaar": "National ID", "pan_number": "National ID",
    "email": "Email Address", "email_address": "Email Address", "emailid": "Email Address",
    "phone": "Phone Number", "mobile": "Phone Number", "cell": "Phone Number",
    "telephone": "Phone Number", "phone_number": "Phone Number", "contact_number": "Phone Number",
    "first_name": "Personal Name", "last_name": "Personal Name", "full_name": "Personal Name",
    "middle_name": "Personal Name", "fname": "Personal Name", "lname": "Personal Name",
    "maiden_name": "Personal Name", "surname": "Personal Name",
    "dob": "Date of Birth", "date_of_birth": "Date of Birth", "birth_date": "Date of Birth",
    "birthdate": "Date of Birth",
    "address": "Physical Address", "street": "Physical Address", "city": "Physical Address",
    "zip": "Physical Address", "zipcode": "Physical Address", "postal_code": "Physical Address",
    "address_line": "Physical Address", "addr": "Physical Address",
    "salary": "Financial - Salary", "wage": "Financial - Salary", "compensation": "Financial - Salary",
    "bank_account": "Financial - Bank", "account_number": "Financial - Bank",
    "routing_number": "Financial - Bank", "iban": "Financial - Bank",
    "credit_card": "Credit Card", "card_number": "Credit Card", "cvv": "Credit Card",
    "card_no": "Credit Card", "cc_number": "Credit Card",
    "password": "Credential", "pwd": "Credential", "secret": "Credential",
    "token": "Credential", "api_key": "Credential",
    "ip_address": "IP Address", "ipv4": "IP Address", "ipv6": "IP Address",
    "gender": "Demographic", "sex": "Demographic", "race": "Demographic",
    "ethnicity": "Demographic", "religion": "Demographic", "marital_status": "Demographic",
}


@router.get("/{client_id}/source/{source_id}/table-columns")
def get_table_columns(client_id: str, source_id: str, schema: str, table: str):
    """Fetch all columns for a specific table and auto-detect PII columns."""
    from sqlalchemy import text as sa_text

    cfg = _client_svc.get_client(client_id)
    if not cfg:
        raise HTTPException(404, "Client not found")
    src = next((s for s in cfg.sources if s.connection.source_id == source_id), None)
    if not src:
        raise HTTPException(404, f"Source '{source_id}' not found")
    conn = src.connection
    try:
        engine = get_source_connection(conn)
        with engine.connect() as db:
            rows = db.execute(sa_text(
                "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.CHARACTER_MAXIMUM_LENGTH, c.IS_NULLABLE, "
                "c.ORDINAL_POSITION "
                "FROM INFORMATION_SCHEMA.COLUMNS c "
                "WHERE c.TABLE_SCHEMA = :schema AND c.TABLE_NAME = :table "
                "ORDER BY c.ORDINAL_POSITION"
            ), {"schema": schema, "table": table}).fetchall()
        engine.dispose()

        # Build PII lookup (normalised, no underscores)
        pii_lookup = {p.replace("_", ""): reason for p, reason in _PII_PATTERNS.items()}

        columns = []
        for col_name, data_type, max_len, nullable, ordinal in rows:
            norm = col_name.lower().replace("_", "")
            pii_reason = None
            for pattern, reason in pii_lookup.items():
                if pattern in norm:
                    pii_reason = reason
                    break
            columns.append({
                "column_name": col_name,
                "data_type": data_type,
                "max_length": max_len,
                "nullable": nullable == "YES",
                "ordinal": ordinal,
                "is_pii": pii_reason is not None,
                "pii_reason": pii_reason,
            })
        return {"schema": schema, "table": table, "columns": columns}
    except Exception as exc:
        logger.warning("Column fetch failed for %s.%s: %s", schema, table, exc)
        raise HTTPException(500, f"Column fetch failed: {exc}")


class PIISaveRequest(BaseModel):
    """Save PII column configuration for a table."""
    schema_name: str
    table_name: str
    pii_columns: list[str] = []  # list of column names marked as PII


@router.put("/{client_id}/pii-config")
def save_pii_config(client_id: str, payload: PIISaveRequest):
    """Save PII column selections into job config AND persist to Snowflake metadata."""
    cfg = _client_svc.get_client(client_id)
    if not cfg:
        raise HTTPException(404, "Client not found")
    if not cfg.snowflake_env:
        raise HTTPException(400, "No Snowflake environment configured")

    # Update the table_jobs entry with pii_columns
    mc = cfg.snowflake_env.metadata_config
    if mc and mc.table_jobs:
        for tj in mc.table_jobs:
            if tj.source_schema == payload.schema_name and tj.source_table == payload.table_name:
                tj.pii_columns = payload.pii_columns
                break
    _client_svc.update_client(client_id, cfg)

    # Persist to Snowflake metadata table
    try:
        from app.engine.snowflake_connector import get_snowflake_connection
        import json

        sf_conn = get_snowflake_connection(cfg.snowflake_env)
        cur = sf_conn.cursor()
        cur.execute(f"USE DATABASE METACONFIGDB")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS MIGRATION_METADATA")
        cur.execute(f"USE SCHEMA MIGRATION_METADATA")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS PII_COLUMN_CONFIG (
                CLIENT_ID       VARCHAR(200),
                SOURCE_SCHEMA   VARCHAR(200),
                SOURCE_TABLE    VARCHAR(200),
                PII_COLUMNS     VARCHAR(8000),
                COLUMN_COUNT    INTEGER,
                UPDATED_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                PRIMARY KEY (CLIENT_ID, SOURCE_SCHEMA, SOURCE_TABLE)
            )
        """)
        # Merge (upsert)
        pii_json = json.dumps(payload.pii_columns)
        cur.execute("""
            MERGE INTO PII_COLUMN_CONFIG tgt
            USING (SELECT %s AS CLIENT_ID, %s AS SOURCE_SCHEMA, %s AS SOURCE_TABLE,
                          %s AS PII_COLUMNS, %s AS COLUMN_COUNT) src
            ON tgt.CLIENT_ID = src.CLIENT_ID
               AND tgt.SOURCE_SCHEMA = src.SOURCE_SCHEMA
               AND tgt.SOURCE_TABLE = src.SOURCE_TABLE
            WHEN MATCHED THEN UPDATE SET
                PII_COLUMNS = src.PII_COLUMNS,
                COLUMN_COUNT = src.COLUMN_COUNT,
                UPDATED_AT = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT
                (CLIENT_ID, SOURCE_SCHEMA, SOURCE_TABLE, PII_COLUMNS, COLUMN_COUNT)
                VALUES (src.CLIENT_ID, src.SOURCE_SCHEMA, src.SOURCE_TABLE, src.PII_COLUMNS, src.COLUMN_COUNT)
        """, (client_id, payload.schema_name, payload.table_name, pii_json, len(payload.pii_columns)))
        sf_conn.close()
    except Exception as exc:
        logger.warning("Failed to persist PII config to Snowflake: %s", exc)

    count = len(payload.pii_columns)
    label = "No PII columns" if count == 0 else f"{count} PII column(s)"
    return {"success": True, "message": f"{label} saved for {payload.schema_name}.{payload.table_name}"}
