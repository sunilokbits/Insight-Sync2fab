"""Chatbot API – Migration & Database Assistant."""

from __future__ import annotations

import logging

from fastapi import APIRouter
from pydantic import BaseModel

from app.services.chatbot_service import ChatbotService

router = APIRouter()
logger = logging.getLogger(__name__)
_service = ChatbotService()


class ChatMessageRequest(BaseModel):
    message: str
    client_id: str = "default"


class ChatMessageResponse(BaseModel):
    reply: str


@router.post("/message", response_model=ChatMessageResponse)
async def send_message(payload: ChatMessageRequest):
    """Return an assistant reply for the given user message.

    Real data questions (e.g. "how many jobs migrated in the last 10
    days") are answered by the Data Agent against live LH_Control
    metadata; everything else falls back to the canned FAQ rules.
    """
    reply = await _service.get_reply(payload.message, client_id=payload.client_id)
    return ChatMessageResponse(reply=reply)


@router.get("/welcome")
async def get_welcome():
    """Return the welcome message and suggested prompts for the chat widget."""
    return {
        "welcome_message": _service.welcome_message(),
        "suggested_prompts": _service.suggested_prompts(),
        "suggested_categories": _service.suggested_prompt_categories(),
    }
