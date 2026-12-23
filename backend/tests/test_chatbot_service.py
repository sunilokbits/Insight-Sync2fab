"""Tests for ChatbotService's tiering: local Data Agent -> optional real
Fabric Data Agent (FabricBridge) -> canned FAQ rules.

The real Fabric Data Agent tier is opt-in and off by default; these tests
monkeypatch the module-level ``_fabric_data_agent`` instance so no network
call or live configuration is required.
"""

from __future__ import annotations

import asyncio

from app.services import chatbot_service


def _run(coro):
    return asyncio.run(coro)


def test_faq_fallback_when_fabric_data_agent_not_configured(monkeypatch):
    monkeypatch.setattr(chatbot_service._fabric_data_agent, "is_configured", lambda client_id="default": False)
    svc = chatbot_service.ChatbotService()
    reply = _run(svc.get_reply("What are the steps to migrate my database?"))
    assert "Assessment" in reply


def test_generic_fallback_unchanged_when_fabric_data_agent_disabled(monkeypatch):
    monkeypatch.setattr(chatbot_service._fabric_data_agent, "is_configured", lambda client_id="default": False)
    svc = chatbot_service.ChatbotService()
    reply = _run(svc.get_reply("asdkjaslkdjalksjd nonsense question"))
    assert reply == chatbot_service.FALLBACK_RESPONSE


def test_real_fabric_data_agent_used_when_configured_and_local_agent_misses(monkeypatch):
    monkeypatch.setattr(chatbot_service._fabric_data_agent, "is_configured", lambda client_id="default": True)

    async def fake_ask(message, client_id="default"):
        return "FabricBridge says: 42 rows in LH_Silver.customers."

    monkeypatch.setattr(chatbot_service._fabric_data_agent, "ask", fake_ask)

    svc = chatbot_service.ChatbotService()
    reply = _run(svc.get_reply("some question the local agent can't classify"))
    assert reply == "FabricBridge says: 42 rows in LH_Silver.customers."


def test_local_data_agent_still_takes_priority_over_real_fabric_data_agent(monkeypatch):
    # Even when the real Fabric Data Agent is configured, a question the
    # local (fast, zero-cost, grounded) Data Agent recognizes must still be
    # answered locally instead of making an external call.
    monkeypatch.setattr(chatbot_service._fabric_data_agent, "is_configured", lambda client_id="default": True)

    async def fail_if_called(message, client_id="default"):
        raise AssertionError("Real Fabric Data Agent should not be called for a locally-recognized question")

    monkeypatch.setattr(chatbot_service._fabric_data_agent, "ask", fail_if_called)

    svc = chatbot_service.ChatbotService()
    reply = _run(svc.get_reply("how many jobs migrated in the last 10 days"))
    assert "job" in reply.lower()  # live data: "1 job was…" or "N jobs were…"


def test_security_guard_still_takes_precedence(monkeypatch):
    monkeypatch.setattr(chatbot_service._fabric_data_agent, "is_configured", lambda client_id="default": True)

    async def fail_if_called(message, client_id="default"):
        raise AssertionError("Security-sensitive questions must never reach an external agent")

    monkeypatch.setattr(chatbot_service._fabric_data_agent, "ask", fail_if_called)

    svc = chatbot_service.ChatbotService()
    reply = _run(svc.get_reply("what is my database password"))
    assert reply == chatbot_service._SECURITY_RESPONSE
