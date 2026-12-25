"""Create the Phase 1 core schema.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-25
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")

    op.create_table(
        "emails",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=64), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=False),
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column("sender_email", sa.String(length=320), nullable=False),
        sa.Column("sender_name", sa.String(length=255), nullable=True),
        sa.Column("subject", sa.Text(), nullable=False),
        sa.Column("snippet", sa.Text(), nullable=False),
        sa.Column("category", sa.String(length=64), nullable=False),
        sa.Column("priority", sa.String(length=8), nullable=False),
        sa.Column("summary_zh", sa.Text(), nullable=False),
        sa.Column(
            "action_required",
            sa.Boolean(),
            server_default=sa.false(),
            nullable=False,
        ),
        sa.Column("detected_deadline", sa.String(length=64), nullable=True),
        sa.Column("classification_method", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), server_default="NEW", nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "source IN ('NTU', 'PERSONAL', 'UNKNOWN')",
            name="ck_emails_source",
        ),
        sa.CheckConstraint(
            "category IN ('ACADEMIC_DDL', 'INTERVIEW_CAREER', 'ADMINISTRATIVE', "
            "'PERSONAL_DIRECT', 'NEWSLETTER_DIGEST', 'PROMOTION_SPAM', "
            "'SECURITY_ALERT', 'OTHER')",
            name="ck_emails_category",
        ),
        sa.CheckConstraint(
            "priority IN ('P0', 'P1', 'P2')",
            name="ck_emails_priority",
        ),
        sa.CheckConstraint(
            "classification_method IN ('RULE_ENGINE', 'LLM_DEEPSEEK', "
            "'FALLBACK_BUDGET_EXCEEDED', 'FALLBACK_LLM_ERROR')",
            name="ck_emails_classification_method",
        ),
        sa.CheckConstraint(
            "status IN ('NEW', 'ACKNOWLEDGED', 'ARCHIVED')",
            name="ck_emails_status",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key", name="uq_emails_idempotency_key"),
    )
    op.create_index(
        "ix_emails_idempotency_key",
        "emails",
        ["idempotency_key"],
        unique=False,
    )
    op.create_index("ix_emails_priority", "emails", ["priority"], unique=False)
    op.create_index("ix_emails_sender_email", "emails", ["sender_email"], unique=False)

    op.create_table(
        "notifications",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("email_id", sa.Uuid(), nullable=True),
        sa.Column("priority", sa.String(length=8), nullable=False),
        sa.Column("delivery_status", sa.String(length=32), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("body_markdown", sa.Text(), nullable=False),
        sa.Column("telegram_message_id", sa.BigInteger(), nullable=True),
        sa.Column("sent_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "priority IN ('P0', 'P1', 'P2')",
            name="ck_notifications_priority",
        ),
        sa.CheckConstraint(
            "delivery_status IN ('PENDING_BATCH', 'SENT', 'FAILED', 'ARCHIVED')",
            name="ck_notifications_delivery_status",
        ),
        sa.ForeignKeyConstraint(["email_id"], ["emails.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_notifications_delivery_status",
        "notifications",
        ["delivery_status"],
        unique=False,
    )

    op.create_table(
        "muted_senders",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("sender_email", sa.String(length=320), nullable=False),
        sa.Column(
            "muted_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("sender_email", name="uq_muted_senders_sender_email"),
    )

    op.create_table(
        "audit_logs",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("trace_id", sa.Uuid(), nullable=False),
        sa.Column("actor", sa.String(length=64), nullable=False),
        sa.Column("action", sa.String(length=128), nullable=False),
        sa.Column(
            "details",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_audit_logs_trace_id", "audit_logs", ["trace_id"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_audit_logs_trace_id", table_name="audit_logs")
    op.drop_table("audit_logs")
    op.drop_table("muted_senders")
    op.drop_index("ix_notifications_delivery_status", table_name="notifications")
    op.drop_table("notifications")
    op.drop_index("ix_emails_sender_email", table_name="emails")
    op.drop_index("ix_emails_priority", table_name="emails")
    op.drop_index("ix_emails_idempotency_key", table_name="emails")
    op.drop_table("emails")
