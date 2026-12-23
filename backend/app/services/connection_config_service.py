"""Non-sensitive connection configuration store for the Settings page's
Test Connection feature.

``config.json`` holds ONLY non-sensitive source/destination fields (host,
port, database, username, workspace, tenant id, etc.). Passwords, tokens
and client secrets are NEVER written here — they are fetched from Azure
Key Vault (see ``keyvault_service.py``) at the moment Test Connection runs
and are never persisted to disk.
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Optional

from pydantic import BaseModel, Field

_STORE_DIR = Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))
_CONFIG_FILE = "config.json"

_lock = threading.Lock()


class SourceConnectionConfig(BaseModel):
    """Non-sensitive source connection fields — no password field."""

    source_type: str = ""
    host: str = ""
    port: Optional[int] = None
    database: str = ""
    username: str = ""
    use_ssl: bool = False
    # Snowflake-source specific
    account: Optional[str] = None
    warehouse: Optional[str] = None
    role: Optional[str] = None
    snowflake_schema: Optional[str] = None


class DestinationConnectionConfig(BaseModel):
    """Non-sensitive destination (Fabric) connection fields — no secret field."""

    destination_type: str = ""
    workspace: str = ""
    item_type: Optional[str] = None
    lakehouse: Optional[str] = None
    warehouse: Optional[str] = None
    target_schema: Optional[str] = None
    tenant_id: Optional[str] = None
    aad_client_id: Optional[str] = None
    onelake_endpoint: Optional[str] = None


class KeyVaultConfig(BaseModel):
    """Per-client Key Vault addressing — names only, never secret values.

    Different clients can use entirely different vaults and/or different
    secret-naming conventions. All fields are optional: when omitted, the
    service falls back to the platform default vault
    (``kv-dbxmigrator-west3``) and the standard ``source-<Type>-password`` /
    ``destination-<Type>-password`` naming convention.
    """

    vault_name: Optional[str] = Field(
        None, description="Key Vault name only, e.g. 'kv-dbxmigrator-west3' (no https://)"
    )
    vault_url: Optional[str] = Field(
        None, description="Full vault URL override, e.g. for sovereign/gov clouds"
    )
    # Per-type secret name overrides, e.g. {"snowflake": "my-sf-secret",
    # "azure_sql": "my-sql-secret"}. Keyed by source/destination type so that
    # saving an override while one type is selected can never change which
    # secret a different type uses.
    source_secret_names: dict[str, str] = Field(
        default_factory=dict, description="Secret name override per source type"
    )
    destination_secret_names: dict[str, str] = Field(
        default_factory=dict, description="Secret name override per destination type"
    )
    # Legacy single-name overrides (pre per-type). Still read for backward
    # compatibility — see keyvault_service.source_secret_override — but no
    # longer written: save_keyvault folds them into the per-type maps.
    source_secret_name: Optional[str] = Field(
        None, description="Legacy: single source secret name override (type-agnostic)"
    )
    destination_secret_name: Optional[str] = Field(
        None, description="Legacy: single destination secret name override (type-agnostic)"
    )


class KeyVaultSaveRequest(BaseModel):
    """Payload from the Settings page's Key Vault section. The secret names
    apply only to the source/destination type selected when saving."""

    vault_name: Optional[str] = None
    vault_url: Optional[str] = None
    source_type: Optional[str] = None
    source_secret_name: Optional[str] = None
    destination_type: Optional[str] = None
    destination_secret_name: Optional[str] = None


class ClientConnectionConfig(BaseModel):
    client_id: str
    source: Optional[SourceConnectionConfig] = None
    destination: Optional[DestinationConnectionConfig] = None
    keyvault: Optional[KeyVaultConfig] = None


class ConnectionConfigService:
    """Reads/writes the single non-sensitive ``config.json`` file, keyed by
    ``client_id``."""

    def __init__(self, store_dir: Path = _STORE_DIR):
        self._dir = store_dir
        self._dir.mkdir(parents=True, exist_ok=True)
        self._path = self._dir / _CONFIG_FILE

    def _read_all(self) -> dict:
        if not self._path.exists():
            return {}
        try:
            return json.loads(self._path.read_text(encoding="utf-8"))
        except Exception:
            return {}

    def _write_all(self, data: dict) -> None:
        self._path.write_text(json.dumps(data, indent=2), encoding="utf-8")

    def get(self, client_id: str) -> ClientConnectionConfig:
        with _lock:
            data = self._read_all().get(client_id, {})
        return ClientConnectionConfig(
            client_id=client_id,
            source=SourceConnectionConfig(**data["source"]) if data.get("source") else None,
            destination=DestinationConnectionConfig(**data["destination"]) if data.get("destination") else None,
            keyvault=KeyVaultConfig(**data["keyvault"]) if data.get("keyvault") else None,
        )

    def save_source(self, client_id: str, cfg: SourceConnectionConfig) -> SourceConnectionConfig:
        with _lock:
            data = self._read_all()
            entry = data.get(client_id, {})
            entry["source"] = cfg.model_dump()
            data[client_id] = entry
            self._write_all(data)
        return cfg

    def save_destination(self, client_id: str, cfg: DestinationConnectionConfig) -> DestinationConnectionConfig:
        with _lock:
            data = self._read_all()
            entry = data.get(client_id, {})
            entry["destination"] = cfg.model_dump()
            data[client_id] = entry
            self._write_all(data)
        return cfg

    def save_keyvault(self, client_id: str, req: KeyVaultSaveRequest) -> KeyVaultConfig:
        """Save the vault address and the secret-name overrides for the
        selected source/destination type only; overrides already saved for
        other types are kept. A blank name clears that type's override."""
        from app.services import keyvault_service

        with _lock:
            data = self._read_all()
            entry = data.get(client_id, {})
            cfg = keyvault_service.migrate_legacy_overrides(
                KeyVaultConfig(**entry["keyvault"]) if entry.get("keyvault") else KeyVaultConfig()
            )
            cfg.vault_name = req.vault_name
            if req.vault_url is not None:  # the Settings page has no URL field; keep any saved one
                cfg.vault_url = req.vault_url
            for types, key, name in (
                (cfg.source_secret_names, req.source_type, req.source_secret_name),
                (cfg.destination_secret_names, req.destination_type, req.destination_secret_name),
            ):
                if not key:
                    continue
                if name:
                    types[key] = name
                else:
                    types.pop(key, None)
            entry["keyvault"] = cfg.model_dump()
            data[client_id] = entry
            self._write_all(data)
        return cfg
