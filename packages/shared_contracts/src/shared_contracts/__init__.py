"""Shared contracts and runtime utilities for Jarvis services."""

from shared_contracts.events import (
    ClassificationMethod,
    EmailCategory,
    EmailProcessedEvent,
    EmailProcessedPayload,
    EmailSource,
    EventEnvelope,
    Priority,
)
from shared_contracts.llm import (
    BudgetStatusResponse,
    ClassifyEmailRequest,
    ClassifyEmailResponse,
)
from shared_contracts.logging import TraceIDMiddleware, configure_logging, get_trace_id
from shared_contracts.notifications import (
    InlineButton,
    SystemStatusSummaryResponse,
    TelegramCallbackRequest,
    TelegramCallbackResponse,
    TelegramPushRequest,
    TelegramPushResponse,
)
from shared_contracts.security import verify_bearer_token

__all__ = [
    "BudgetStatusResponse",
    "ClassificationMethod",
    "ClassifyEmailRequest",
    "ClassifyEmailResponse",
    "EmailCategory",
    "EmailProcessedEvent",
    "EmailProcessedPayload",
    "EmailSource",
    "EventEnvelope",
    "InlineButton",
    "Priority",
    "SystemStatusSummaryResponse",
    "TelegramCallbackRequest",
    "TelegramCallbackResponse",
    "TelegramPushRequest",
    "TelegramPushResponse",
    "TraceIDMiddleware",
    "configure_logging",
    "get_trace_id",
    "verify_bearer_token",
]
