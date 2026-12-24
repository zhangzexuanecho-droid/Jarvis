"""Telegram notification and inline-action contracts."""

import re
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from shared_contracts.events import Priority
from shared_contracts.llm import BudgetStatusResponse

_CALLBACK_PATTERN = re.compile(r"^act:[a-z][a-z0-9_-]*:[^\s:]+$")
_TELEGRAM_CALLBACK_BYTE_LIMIT = 64


class InlineButton(BaseModel):
    """One Telegram inline-keyboard button."""

    text: str = Field(min_length=1)
    callback_data: str

    @field_validator("callback_data")
    @classmethod
    def validate_callback_data(cls, value: str) -> str:
        if len(value.encode("utf-8")) > _TELEGRAM_CALLBACK_BYTE_LIMIT:
            raise ValueError("callback_data must not exceed 64 UTF-8 bytes")
        if not _CALLBACK_PATTERN.fullmatch(value):
            raise ValueError("callback_data must use the act:<action>:<entity_id> format")
        return value


class TelegramPushRequest(BaseModel):
    """Internal request used to push a notification to Telegram."""

    notification_id: UUID
    priority: Priority
    title: str = Field(min_length=1)
    body_markdown: str = Field(min_length=1)
    buttons: list[list[InlineButton]] = Field(default_factory=list)


class TelegramPushResponse(BaseModel):
    """Telegram message identifier returned after a successful push."""

    telegram_message_id: int


class TelegramCallbackRequest(BaseModel):
    """Callback payload forwarded from Telegram to core."""

    telegram_user_id: int
    callback_data: str = Field(min_length=1)
    telegram_message_id: int
    telegram_chat_id: int


class TelegramCallbackResponse(BaseModel):
    """Result returned to the Telegram gateway after handling a callback."""

    success: bool
    updated_text_suffix: str
    toast_message: str


class SystemStatusSummaryResponse(BaseModel):
    """Daily email triage and LLM budget summary for the status command."""

    date_sgt: str
    p0_count: int = Field(ge=0)
    p1_count: int = Field(ge=0)
    p2_count: int = Field(ge=0)
    pending_batch_count: int = Field(ge=0)
    budget: BudgetStatusResponse
