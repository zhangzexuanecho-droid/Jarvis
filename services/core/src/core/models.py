"""SQLAlchemy models for the Phase 1 core schema."""

from datetime import datetime
from enum import StrEnum
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    false,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class EmailStatus(StrEnum):
    """Lifecycle status of an ingested email."""

    NEW = "NEW"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    ARCHIVED = "ARCHIVED"


class NotificationDeliveryStatus(StrEnum):
    """Delivery status of a notification or digest."""

    PENDING_BATCH = "PENDING_BATCH"
    SENT = "SENT"
    FAILED = "FAILED"
    ARCHIVED = "ARCHIVED"


class Base(DeclarativeBase):
    """Declarative base shared by all core models."""


class Email(Base):
    """A classified email persisted for deterministic triage."""

    __tablename__ = "emails"
    __table_args__ = (
        CheckConstraint(
            "source IN ('NTU', 'PERSONAL', 'UNKNOWN')",
            name="ck_emails_source",
        ),
        CheckConstraint(
            "category IN ('ACADEMIC_DDL', 'INTERVIEW_CAREER', 'ADMINISTRATIVE', "
            "'PERSONAL_DIRECT', 'NEWSLETTER_DIGEST', 'PROMOTION_SPAM', "
            "'SECURITY_ALERT', 'OTHER')",
            name="ck_emails_category",
        ),
        CheckConstraint("priority IN ('P0', 'P1', 'P2')", name="ck_emails_priority"),
        CheckConstraint(
            "classification_method IN ('RULE_ENGINE', 'LLM_DEEPSEEK', "
            "'FALLBACK_BUDGET_EXCEEDED', 'FALLBACK_LLM_ERROR')",
            name="ck_emails_classification_method",
        ),
        CheckConstraint(
            "status IN ('NEW', 'ACKNOWLEDGED', 'ARCHIVED')",
            name="ck_emails_status",
        ),
        UniqueConstraint("idempotency_key", name="uq_emails_idempotency_key"),
        Index("ix_emails_idempotency_key", "idempotency_key"),
        Index("ix_emails_sender_email", "sender_email"),
        Index("ix_emails_priority", "priority"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    idempotency_key: Mapped[str] = mapped_column(String(64), nullable=False)
    message_id: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    sender_email: Mapped[str] = mapped_column(String(320), nullable=False)
    sender_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    subject: Mapped[str] = mapped_column(Text, nullable=False)
    snippet: Mapped[str] = mapped_column(Text, nullable=False)
    category: Mapped[str] = mapped_column(String(64), nullable=False)
    priority: Mapped[str] = mapped_column(String(8), nullable=False)
    summary_zh: Mapped[str] = mapped_column(Text, nullable=False)
    action_required: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
    )
    detected_deadline: Mapped[str | None] = mapped_column(String(64), nullable=True)
    classification_method: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=EmailStatus.NEW.value,
        server_default=EmailStatus.NEW.value,
    )
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class Notification(Base):
    """A Telegram notification, queued digest item, or system alert."""

    __tablename__ = "notifications"
    __table_args__ = (
        CheckConstraint(
            "priority IN ('P0', 'P1', 'P2')",
            name="ck_notifications_priority",
        ),
        CheckConstraint(
            "delivery_status IN ('PENDING_BATCH', 'SENT', 'FAILED', 'ARCHIVED')",
            name="ck_notifications_delivery_status",
        ),
        Index("ix_notifications_delivery_status", "delivery_status"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    email_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("emails.id"),
        nullable=True,
    )
    priority: Mapped[str] = mapped_column(String(8), nullable=False)
    delivery_status: Mapped[str] = mapped_column(String(32), nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    body_markdown: Mapped[str] = mapped_column(Text, nullable=False)
    telegram_message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class MutedSender(Base):
    """A lowercased sender address whose future emails are silently archived."""

    __tablename__ = "muted_senders"
    __table_args__ = (UniqueConstraint("sender_email", name="uq_muted_senders_sender_email"),)

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    sender_email: Mapped[str] = mapped_column(String(320), nullable=False)
    muted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class AuditLog(Base):
    """Append-only audit record for state-changing core actions."""

    __tablename__ = "audit_logs"
    __table_args__ = (Index("ix_audit_logs_trace_id", "trace_id"),)

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    trace_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    actor: Mapped[str] = mapped_column(String(64), nullable=False)
    action: Mapped[str] = mapped_column(String(128), nullable=False)
    details: Mapped[dict[str, object]] = mapped_column(
        JSON().with_variant(JSONB(), "postgresql"),
        nullable=False,
        default=dict,
        server_default=text("'{}'"),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
