"""Event-stream contracts shared across Jarvis services."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal
from uuid import RFC_4122, UUID

from pydantic import BaseModel, Field, field_validator

from shared_contracts._validators import validate_iso_deadline


class Priority(StrEnum):
    """Notification priority assigned during email triage."""

    P0 = "P0"
    P1 = "P1"
    P2 = "P2"


class EmailSource(StrEnum):
    """Originating mailbox or forwarding source."""

    NTU = "NTU"
    PERSONAL = "PERSONAL"
    UNKNOWN = "UNKNOWN"


class EmailCategory(StrEnum):
    """Deterministic category assigned to a processed email."""

    ACADEMIC_DDL = "ACADEMIC_DDL"
    INTERVIEW_CAREER = "INTERVIEW_CAREER"
    ADMINISTRATIVE = "ADMINISTRATIVE"
    PERSONAL_DIRECT = "PERSONAL_DIRECT"
    NEWSLETTER_DIGEST = "NEWSLETTER_DIGEST"
    PROMOTION_SPAM = "PROMOTION_SPAM"
    SECURITY_ALERT = "SECURITY_ALERT"
    OTHER = "OTHER"


class ClassificationMethod(StrEnum):
    """Mechanism that produced the classification."""

    RULE_ENGINE = "RULE_ENGINE"
    LLM_DEEPSEEK = "LLM_DEEPSEEK"
    FALLBACK_BUDGET_EXCEEDED = "FALLBACK_BUDGET_EXCEEDED"
    FALLBACK_LLM_ERROR = "FALLBACK_LLM_ERROR"


def _require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must include timezone information")
    return value.astimezone(UTC)


def _require_uuid4(value: UUID) -> UUID:
    if value.version != 4 or value.variant != RFC_4122:
        raise ValueError("identifier must be a UUIDv4")
    return value


class EmailProcessedPayload(BaseModel):
    """Structured result published after an email is classified."""

    message_id: str = Field(min_length=1)
    source: EmailSource
    sender_email: str = Field(min_length=1, max_length=320)
    sender_name: str | None = None
    subject: str = Field(min_length=1)
    received_at: datetime
    snippet: str = Field(max_length=300)
    category: EmailCategory
    priority: Priority
    summary_zh: str = Field(min_length=1, max_length=200)
    action_required: bool
    detected_deadline: str | None = None
    classification_method: ClassificationMethod
    matched_rule_name: str | None = None

    @field_validator("received_at")
    @classmethod
    def validate_received_at(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @field_validator("detected_deadline")
    @classmethod
    def validate_detected_deadline(cls, value: str | None) -> str | None:
        return validate_iso_deadline(value)


class EventEnvelope(BaseModel):
    """Envelope wrapped around every Redis Stream event."""

    event_id: UUID
    trace_id: UUID
    event_type: Literal["email.processed.v1"]
    idempotency_key: str = Field(
        min_length=64,
        max_length=64,
        pattern=r"^[0-9a-f]{64}$",
    )
    occurred_at: datetime
    payload: EmailProcessedPayload

    @field_validator("event_id", "trace_id")
    @classmethod
    def validate_uuid4(cls, value: UUID) -> UUID:
        return _require_uuid4(value)

    @field_validator("occurred_at")
    @classmethod
    def validate_occurred_at(cls, value: datetime) -> datetime:
        return _require_utc(value)


class EmailProcessedEvent(EventEnvelope):
    """Named event contract used by the email-processing pipeline."""
