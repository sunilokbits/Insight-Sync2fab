"""Persistent, UI-editable configuration for chatbot-related integrations.

Currently holds only the real Fabric Data Agent ("FabricBridge") settings
(workspace id, data agent id, enabled flag, timeout), but is named/shaped
generically so future chatbot-related settings can be added the same way.

Mirrors ``connection_config_service.py``'s pattern: a single JSON file,
keyed by ``client_id``, holding ONLY non-sensitive fields (workspace/agent
GUIDs are addressing information, not credentials — the real Fabric
service-principal secret is still resolved from Azure Key Vault at call
time, never stored here).

Values saved here take precedence over the ``FABRIC_DATA_AGENT_*``
environment variables (see ``fabric_data_agent_client.py``) for any field
that's explicitly set; an unset (``None``) field falls back to the
environment variable so existing Docker/App Service/`.env` configuration
keeps working until someone overrides it from the Settings UI.
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Optional

from pydantic import BaseModel, Field

_STORE_DIR = Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))
_CONFIG_FILE = "chatbot_config.json"

_lock = threading.Lock()


class FabricDataAgentConfig(BaseModel):
    """Non-sensitive, UI-editable settings for the real FabricBridge
    integration. Any field left ``None`` falls back to its
    ``FABRIC_DATA_AGENT_*`` environment variable."""

    enabled: Optional[bool] = Field(None, description="Overrides FABRIC_DATA_AGENT_ENABLED")
    workspace_id: Optional[str] = Field(None, description="Overrides FABRIC_DATA_AGENT_WORKSPACE_ID")
    data_agent_id: Optional[str] = Field(None, description="Overrides FABRIC_DATA_AGENT_ID")
    timeout_seconds: Optional[float] = Field(None, description="Overrides FABRIC_DATA_AGENT_TIMEOUT_SECONDS")


class ClientChatbotConfig(BaseModel):
    client_id: str
    fabric_data_agent: Optional[FabricDataAgentConfig] = None


class ChatbotConfigService:
    """Reads/writes the single non-sensitive ``chatbot_config.json`` file,
    keyed by ``client_id``."""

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

    def get(self, client_id: str) -> ClientChatbotConfig:
        with _lock:
            data = self._read_all().get(client_id, {})
            return ClientChatbotConfig(
                client_id=client_id,
                fabric_data_agent=FabricDataAgentConfig(**data["fabric_data_agent"])
                if data.get("fabric_data_agent") else None,
            )

    def save_fabric_data_agent(self, client_id: str, cfg: FabricDataAgentConfig) -> FabricDataAgentConfig:
        with _lock:
            data = self._read_all()
            client_data = data.get(client_id, {})
            client_data["fabric_data_agent"] = cfg.model_dump()
            data[client_id] = client_data
            self._write_all(data)
            return cfg
