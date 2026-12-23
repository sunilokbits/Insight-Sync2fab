"""Tests for ChatbotConfigService – persistent, UI-editable, per-client
overrides for chatbot-related integrations (currently just the real
Fabric Data Agent / "FabricBridge" settings).

Each test uses a temporary ``store_dir`` so it never touches the real
``backend/migrations/chatbot_config.json`` file.
"""

from __future__ import annotations

from app.services.chatbot_config_service import ChatbotConfigService, FabricDataAgentConfig


def test_get_returns_empty_config_when_nothing_saved(tmp_path):
    svc = ChatbotConfigService(store_dir=tmp_path)
    cfg = svc.get("default")
    assert cfg.client_id == "default"
    assert cfg.fabric_data_agent is None


def test_save_then_get_round_trips(tmp_path):
    svc = ChatbotConfigService(store_dir=tmp_path)
    saved = svc.save_fabric_data_agent(
        "default",
        FabricDataAgentConfig(enabled=True, workspace_id="ws-123", data_agent_id="agent-456"),
    )
    assert saved.workspace_id == "ws-123"

    cfg = svc.get("default")
    assert cfg.fabric_data_agent is not None
    assert cfg.fabric_data_agent.enabled is True
    assert cfg.fabric_data_agent.workspace_id == "ws-123"
    assert cfg.fabric_data_agent.data_agent_id == "agent-456"


def test_save_persists_to_disk_across_instances(tmp_path):
    svc1 = ChatbotConfigService(store_dir=tmp_path)
    svc1.save_fabric_data_agent("default", FabricDataAgentConfig(enabled=False, workspace_id="ws-999"))

    svc2 = ChatbotConfigService(store_dir=tmp_path)
    cfg = svc2.get("default")
    assert cfg.fabric_data_agent.enabled is False
    assert cfg.fabric_data_agent.workspace_id == "ws-999"


def test_configs_are_isolated_per_client(tmp_path):
    svc = ChatbotConfigService(store_dir=tmp_path)
    svc.save_fabric_data_agent("client-a", FabricDataAgentConfig(workspace_id="ws-a"))
    svc.save_fabric_data_agent("client-b", FabricDataAgentConfig(workspace_id="ws-b"))

    assert svc.get("client-a").fabric_data_agent.workspace_id == "ws-a"
    assert svc.get("client-b").fabric_data_agent.workspace_id == "ws-b"


def test_unset_fields_stay_none(tmp_path):
    svc = ChatbotConfigService(store_dir=tmp_path)
    svc.save_fabric_data_agent("default", FabricDataAgentConfig(data_agent_id="agent-only"))
    cfg = svc.get("default").fabric_data_agent
    assert cfg.data_agent_id == "agent-only"
    assert cfg.enabled is None
    assert cfg.workspace_id is None
    assert cfg.timeout_seconds is None
