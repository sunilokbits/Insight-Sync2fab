"""Fabric Data Agent (real) client – calls a *published* Microsoft Fabric
Data Agent (e.g. the "FabricBridge" AI Skill) over its Model Context
Protocol (MCP) endpoint, and returns the LLM-grounded answer text.

This is deliberately kept separate from :mod:`data_agent_service`, which
answers questions locally against LH_Control metadata with zero external
calls. This module makes a REAL outbound call to Fabric's managed
Azure OpenAI Assistant behind the published data agent, so it is:

* **Opt-in** – only used when enabled (see :class:`FabricDataAgentClient`'s
  config resolution below) and a workspace id + data agent id are
  configured. Configurable two ways, checked in this order per field:
  1. Per-client override saved via the Settings UI (**ChatBot Config**
     tab) — persisted non-sensitively by ``chatbot_config_service.py``.
  2. ``FABRIC_DATA_AGENT_*`` environment variables — real OS/Docker/App
     Service env vars, or ``backend/.env`` for local dev (this module
     loads it via ``python-dotenv`` automatically).
  When neither source yields a value for a required field,
  :meth:`FabricDataAgentClient.is_configured` returns ``False`` and
  callers should skip straight to the local Data Agent / FAQ fallback.
* **Never raises** – any failure (missing config, auth failure, network
  error, timeout, malformed response) is caught and logged; callers get
  ``None`` back and fall through to the next tier, exactly like
  ``DataAgentService.answer()``.

Integration pattern (per Microsoft Learn, "Data agent as Model Context
Protocol server"): a published Fabric data agent exposes a single MCP
tool over streamable HTTP at::

    https://api.fabric.microsoft.com/v1/mcp/workspaces/{WorkspaceId}/dataagents/{DataAgentId}/agent

Auth is a bearer token scoped to ``https://api.fabric.microsoft.com/.default``
– the SAME scope and service-principal credentials already used for
OneLake/Fabric REST calls in ``engine.fabric_connector``. This module
reuses that existing credential resolution (per-client Fabric connection
+ Azure Key Vault secret) rather than introducing a new credential
mechanism, so no new secrets are added to the platform.

Note: the older "Assistants API" pattern shown in some Microsoft Learn
tutorials (``fabric_client.beta.threads...``) is being deprecated
(shutdown date August 26, 2026) in favor of this MCP-based endpoint, so
that pattern is intentionally NOT used here.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Optional

from app.engine import fabric_connector as fabric

logger = logging.getLogger(__name__)

# Load backend/.env (if present) into os.environ so FABRIC_DATA_AGENT_* can
# be set there instead of requiring real OS/Docker/App Service environment
# variables. Safe to call more than once; never overrides a variable that's
# already set in the real environment (e.g. Docker/App Service settings
# always win over a stray .env file). No-op if python-dotenv or the file
# is missing — this integration stays fully env-var-driven either way.
try:  # pragma: no cover - import guard
    from dotenv import load_dotenv as _load_dotenv
    _load_dotenv()
except Exception:  # noqa: BLE001
    pass

# ── Configuration (environment variables) ──────────────────────────
# These identify the published Fabric data agent to call (e.g.
# "FabricBridge"). They are NOT secrets — the workspace/agent GUIDs are
# addressing information, not credentials — so plain env vars (set in
# Docker/App Service configuration, or backend/.env for local dev) are
# appropriate, consistent with other non-secret settings like
# MIGRATION_STORE_DIR.
ENV_ENABLED = "FABRIC_DATA_AGENT_ENABLED"
ENV_WORKSPACE_ID = "FABRIC_DATA_AGENT_WORKSPACE_ID"
ENV_AGENT_ID = "FABRIC_DATA_AGENT_ID"
ENV_TIMEOUT_SECONDS = "FABRIC_DATA_AGENT_TIMEOUT_SECONDS"

FABRIC_SCOPE = fabric.FABRIC_SCOPE  # https://api.fabric.microsoft.com/.default
MCP_BASE_URL = "https://api.fabric.microsoft.com/v1/mcp"

try:  # pragma: no cover - import guard, mirrors fabric_connector's style
    import mcp as _mcp
    from mcp.client.streamable_http import create_mcp_http_client as _create_mcp_http_client
    from mcp.client.streamable_http import streamable_http_client as _streamable_http_client
    MCP_AVAILABLE = True
except Exception:  # noqa: BLE001
    _mcp = None
    _create_mcp_http_client = None
    _streamable_http_client = None
    MCP_AVAILABLE = False


class FabricDataAgentError(RuntimeError):
    """Raised internally for unrecoverable calls; always caught by ``ask``."""


def _mcp_url(workspace_id: str, data_agent_id: str) -> str:
    return f"{MCP_BASE_URL}/workspaces/{workspace_id}/dataagents/{data_agent_id}/agent"


def _env_bool(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class _ResolvedConfig:
    enabled: bool
    workspace_id: str
    agent_id: str
    timeout_seconds: float


class FabricDataAgentClient:
    """Calls a published Fabric data agent (MCP) and returns its answer.

    Configuration is resolved per ``client_id`` at call time: a saved
    Settings-UI override (via ``ChatbotConfigService``) takes precedence
    field-by-field over the ``FABRIC_DATA_AGENT_*`` environment variables,
    so changing the workspace/agent id or toggling it on/off from the UI
    takes effect immediately without a restart or redeploy.
    """

    def __init__(self, config_service=None) -> None:
        if config_service is None:
            from app.services.chatbot_config_service import ChatbotConfigService
            config_service = ChatbotConfigService()
        self._config_service = config_service

    def _resolve(self, client_id: str) -> _ResolvedConfig:
        stored = self._config_service.get(client_id).fabric_data_agent

        enabled = stored.enabled if (stored and stored.enabled is not None) else _env_bool(ENV_ENABLED)
        workspace_id = (stored.workspace_id if stored else None) or os.getenv(ENV_WORKSPACE_ID, "")
        agent_id = (stored.data_agent_id if stored else None) or os.getenv(ENV_AGENT_ID, "")
        timeout = stored.timeout_seconds if (stored and stored.timeout_seconds) else None
        if timeout is None:
            try:
                timeout = float(os.getenv(ENV_TIMEOUT_SECONDS, "25"))
            except ValueError:
                timeout = 25.0

        return _ResolvedConfig(
            enabled=bool(enabled),
            workspace_id=(workspace_id or "").strip(),
            agent_id=(agent_id or "").strip(),
            timeout_seconds=float(timeout),
        )

    def is_configured(self, client_id: str = "default") -> bool:
        """True only when the feature is enabled, addressing is present,
        and the ``mcp`` SDK is installed."""
        cfg = self._resolve(client_id)
        return bool(cfg.enabled and cfg.workspace_id and cfg.agent_id and MCP_AVAILABLE)

    async def ask(self, question: str, client_id: str = "default") -> Optional[str]:
        """Ask the published Fabric data agent ``question``.

        Returns the answer text, or ``None`` on any failure/timeout so the
        caller can fall back to the next tier (never raises)."""
        cfg = self._resolve(client_id)
        if not (cfg.enabled and cfg.workspace_id and cfg.agent_id and MCP_AVAILABLE):
            return None
        question = (question or "").strip()
        if not question:
            return None

        import anyio

        try:
            # Token acquisition is synchronous (Key Vault + msal network
            # calls) – run it off the event loop.
            token = await anyio.to_thread.run_sync(self._acquire_token, client_id)
        except Exception:  # noqa: BLE001
            logger.warning("FabricDataAgentClient: could not acquire a Fabric token (client=%s)", client_id)
            return None

        url = _mcp_url(cfg.workspace_id, cfg.agent_id)
        try:
            with anyio.fail_after(cfg.timeout_seconds):
                return await self._call_tool(url, token, question)
        except TimeoutError:
            logger.warning("FabricDataAgentClient: request timed out after %ss", cfg.timeout_seconds)
            return None
        except Exception:  # noqa: BLE001
            logger.warning("FabricDataAgentClient: call failed (workspace=%s)", cfg.workspace_id)
            return None

    def _acquire_token(self, client_id: str) -> str:
        """Reuse the platform's existing Fabric service-principal
        credentials (per-client connection config + Key Vault secret) to
        get a bearer token scoped for the Fabric API — the same
        credentials already used for OneLake/Fabric REST calls."""
        from app.services.fabric_service import FabricService

        conn = FabricService()._resolve_connection(client_id)  # noqa: SLF001
        return fabric.acquire_token(conn, FABRIC_SCOPE)

    async def _call_tool(self, url: str, token: str, question: str) -> Optional[str]:
        """Open an MCP session against the published data agent, discover
        its single tool, call it with ``question``, and return the
        concatenated text of the response."""
        headers = {"Authorization": f"Bearer {token}"}
        async with _create_mcp_http_client(headers=headers) as http_client:
            async with _streamable_http_client(url, http_client=http_client) as (read, write):
                async with _mcp.ClientSession(read, write) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    if not tools.tools:
                        return None
                    tool = tools.tools[0]
                    schema = getattr(tool, "input_schema", None) or getattr(tool, "inputSchema", None) or {}
                    question_arg = next(iter(schema.get("properties", {})), "question")
                    result = await session.call_tool(tool.name, {question_arg: question})
                    texts = [
                        block.text
                        for block in getattr(result, "content", []) or []
                        if getattr(block, "type", None) == "text"
                    ]
                    return "\n".join(texts) if texts else None
