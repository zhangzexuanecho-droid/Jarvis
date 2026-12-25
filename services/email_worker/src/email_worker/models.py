"""Shared internal data models for email ingestion."""

from dataclasses import dataclass
from datetime import datetime

from shared_contracts import (
    ClassificationMethod,
    EmailCategory,
    EmailSource,
    Priority,
)


@dataclass(frozen=True)
class SourcePatterns:
    """Configurable source-domain patterns."""

    ntu_domains: tuple[str, ...]
    personal_domains: tuple[str, ...]


@dataclass(frozen=True)
class RawEmailMessage:
    """Raw RFC 822 message fetched from IMAP."""

    uid: int
    raw_bytes: bytes


@dataclass(frozen=True)
class ParsedEmail:
    """Normalized email data ready for deterministic classification."""

    uid: int
    message_id: str
    idempotency_key: str
    sender_email: str
    sender_name: str | None
    subject: str
    received_at: datetime
    source: EmailSource
    snippet: str
    body_excerpt: str


@dataclass(frozen=True)
class ClassificationDecision:
    """Classification result from a deterministic rule or the LLM gateway."""

    category: EmailCategory
    priority: Priority
    summary_zh: str
    action_required: bool
    detected_deadline: str | None
    classification_method: ClassificationMethod
    matched_rule_name: str | None


@dataclass(frozen=True)
class RuleOutcome:
    """Result returned when a deterministic rule matches."""

    rule_name: str
    dropped: bool
    decision: ClassificationDecision | None
