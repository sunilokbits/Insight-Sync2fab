"""Tests for FabricDataAgentClient – the opt-in, MCP-based integration
with a real, published Fabric Data Agent (e.g. "FabricBridge").

These tests never make a real network call: ``_acquire_token`` and
``_call_tool`` are monkeypatched so we can verify the client's own logic
(config resolution/precedence, graceful failure, tier wiring) without
needing live Fabric credentials, a published agent, or the ``mcp``
package's actual transport behavior.

A fake config service (``_FakeConfigService``) stands in for
``ChatbotConfigService`` so tests are isolated from whatever the real
``backend/migrations/chatbot_config.json`` file on disk happens to
contain.
"""

from __future__ import annotations

import asyncio

from app.services.fabric_data_agent_client import FabricDataAgentClient
from app.services.chatbot_config_service import FabricDataAgentConfig


class _FakeClientConfig:
    def __init__(self, fabric_data_agent=None):
        self.fabric_data_agent = fabric_data_agent


class _FakeConfigService:
    """Stand-in for ChatbotConfigService with no persisted override by
    default (so tests exercise pure environment-variable resolution)."""

    def __init__(self, stored: FabricDataAgentConfig | None = None):
        self._stored = stored

    def get(self, client_id):
        return _FakeClientConfig(fabric_data_agent=self._stored)


def _run(coro):
    return asyncio.run(coro)


def test_not_configured_by_default(monkeypatch):
    monkeypatch.delenv("FABRIC_DATA_AGENT_ENABLED", raising=False)
    monkeypatch.delenv("FABRIC_DATA_AGENT_WORKSPACE_ID", raising=False)
    monkeypatch.delenv("FABRIC_DATA_AGENT_ID", raising=False)
    client = FabricDataAgentClient(config_service=_FakeConfigService())
    assert client.is_configured() is False


def test_ask_returns_none_when_not_configured(monkeypatch):
    monkeypatch.delenv("FABRIC_DATA_AGENT_ENABLED", raising=False)
    client = FabricDataAgentClient(config_service=_FakeConfigService())
    assert _run(client.ask("how many jobs ran?")) is None


def test_is_configured_when_env_and_mcp_present(monkeypatch):
    monkeypatch.setenv("FABRIC_DATA_AGENT_ENABLED", "true")
    monkeypatch.setenv("FABRIC_DATA_AGENT_WORKSPACE_ID", "ws-123")
    monkeypatch.setenv("FABRIC_DATA_AGENT_ID", "agent-456")
    client = FabricDataAgentClient(config_service=_FakeConfigService())
    import app.services.fabric_data_agent_client as mod
    assert client.is_configured() == bool(mod.MCP_AVAILABLE)


def test_stored_config_overrides_env(monkeypatch):
    """A Settings-UI-saved override should win over env vars, field by field."""
    monkeypatch.setenv("FABRIC_DATA_AGENT_ENABLED", "false")
    monkeypatch.setenv("FABRIC_DATA_AGENT_WORKSPACE_ID", "env-ws")
    monkeypatch.setenv("FABRIC_DATA_AGENT_ID", "env-agent")

    stored = FabricDataAgentConfig(enabled=True, workspace_id="ui-ws", data_agent_id="ui-agent")
    client = FabricDataAgentClient(config_service=_FakeConfigService(stored))
    cfg = client._resolve("default")
    assert cfg.enabled is True
    assert cfg.workspace_id == "ui-ws"
    assert cfg.agent_id == "ui-agent"


def test_stored_partial_override_falls_back_to_env_for_unset_fields(monkeypatch):
    monkeypatch.setenv("FABRIC_DATA_AGENT_ENABLED", "true")
    monkeypatch.setenv("FABRIC_DATA_AGENT_WORKSPACE_ID", "env-ws")
    monkeypatch.setenv("FABRIC_DATA_AGENT_ID", "env-agent")

    # Only overrides the agent id — workspace id/enabled should fall back to env.
    stored = FabricDataAgentConfig(data_agent_id="ui-agent")
    client = FabricDataAgentClient(config_service=_FakeConfigService(stored))
    cfg = client._resolve("default")
    assert cfg.enabled is True
    assert cfg.workspace_id == "env-ws"
    assert cfg.agent_id == "ui-agent"


def test_ask_returns_answer_on_success(monkeypatch):
    stored = FabricDataAgentConfig(enabled=True, workspace_id="ws-123", data_agent_id="agent-456")
    client = FabricDataAgentClient(config_service=_FakeConfigService(stored))
    monkeypatch.setattr(client, "_acquire_token", lambda client_id: "fake-token")

    async def fake_call_tool(url, token, question):
        assert token == "fake-token"
        assert "workspaces/ws-123/dataagents/agent-456" in url
        return "3 jobs migrated successfully in the last 10 days."

    monkeypatch.setattr(client, "_call_tool", fake_call_tool)

    reply = _run(client.ask("how many jobs migrated?"))
    assert reply == "3 jobs migrated successfully in the last 10 days."


def test_ask_returns_none_on_token_failure(monkeypatch):
    stored = FabricDataAgentConfig(enabled=True, workspace_id="ws-123", data_agent_id="agent-456")
    client = FabricDataAgentClient(config_service=_FakeConfigService(stored))

    def boom(client_id):
        raise RuntimeError("no credentials")

    monkeypatch.setattr(client, "_acquire_token", boom)
    assert _run(client.ask("how many jobs migrated?")) is None


def test_ask_returns_none_on_call_failure(monkeypatch):
    stored = FabricDataAgentConfig(enabled=True, workspace_id="ws-123", data_agent_id="agent-456")
    client = FabricDataAgentClient(config_service=_FakeConfigService(stored))
    monkeypatch.setattr(client, "_acquire_token", lambda client_id: "fake-token")

    async def fake_call_tool(url, token, question):
        raise RuntimeError("network error")

    monkeypatch.setattr(client, "_call_tool", fake_call_tool)
    assert _run(client.ask("how many jobs migrated?")) is None


def test_ask_returns_none_on_empty_question(monkeypatch):
    stored = FabricDataAgentConfig(enabled=True, workspace_id="ws-123", data_agent_id="agent-456")
    client = FabricDataAgentClient(config_service=_FakeConfigService(stored))
    assert _run(client.ask("   ")) is None

