"""Core persistence, triage, callback, status, and digest logic."""

import json
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import structlog
from shared_contracts import (
    EmailProcessedEvent,
    InlineButton,
    Priority,
    SystemStatusSummaryResponse,
    TelegramCallbackRequest,
    TelegramCallbackResponse,
    TelegramPushRequest,
)
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.clients import LLMGatewayClient, TelegramGatewayClient
from core.models import (
    AuditLog,
    Email,
    EmailStatus,
    MutedSender,
    Notification,
    NotificationDeliveryStatus,
)

type SessionFactory = async_sessionmaker[AsyncSession]

SGT = ZoneInfo("Asia/Singapore")
_CALLBACK_PATTERN = re.compile(r"^act:(ack|mute):([0-9a-fA-F-]{36})$")
_DIGEST_BODY_LIMIT = 3500

logger = structlog.get_logger("core.service")


def _build_p1_digest(items: Sequence[tuple[str, str]]) -> str:
    """Join complete digest lines and append a summary when lines are omitted."""

    lines = [f"- **{title}**: {body}" for title, body in items]
    complete_digest = "\n".join(lines)
    if len(complete_digest) <= _DIGEST_BODY_LIMIT:
        return complete_digest

    selected: list[str] = []
    for line in lines:
        omitted_after_this = len(lines) - len(selected) - 1
        summary = f"... {omitted_after_this} additional P1 email(s) omitted from this digest."
        candidate = "\n".join([*selected, line, summary])
        if len(candidate) > _DIGEST_BODY_LIMIT:
            break
        selected.append(line)

    omitted = len(lines) - len(selected)
    if omitted == 0:
        return "\n".join(selected)
    summary = f"... {omitted} additional P1 email(s) omitted from this digest."
    return "\n".join([*selected, summary])


class CallbackActionError(RuntimeError):
    """Base error for invalid or unprocessable Telegram callback actions."""

    status_code = 400
    error_code = "INVALID_CALLBACK"


class InvalidCallbackError(CallbackActionError):
    """Raised when callback data is malformed or uses an unsupported action."""


class CallbackEmailNotFoundError(CallbackActionError):
    """Raised when a callback references an unknown email."""

    status_code = 404
    error_code = "EMAIL_NOT_FOUND"


class BudgetStatusUnavailableError(RuntimeError):
    """Raised when status summary cannot obtain llm-gateway budget data."""


@dataclass(frozen=True)
class TriageOutcome:
    """Result of processing one email event."""

    email_id: UUID
    priority: Priority
    duplicate: bool
    notified: bool


class CoreService:
    """Implement deterministic triage and internal core operations."""

    def __init__(
        self,
        session_factory: SessionFactory,
        *,
        telegram_client: TelegramGatewayClient,
        llm_client: LLMGatewayClient,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._telegram_client = telegram_client
        self._llm_client = llm_client
        self._clock = clock or (lambda: datetime.now(UTC))

    @staticmethod
    def _trace_uuid() -> UUID:
        trace_id = structlog.contextvars.get_contextvars().get("trace_id")
        if isinstance(trace_id, str):
            try:
                return UUID(trace_id)
            except ValueError:
                return uuid4()
        return uuid4()

    async def _email_by_idempotency_key(
        self,
        session: AsyncSession,
        idempotency_key: str,
    ) -> Email | None:
        return await session.scalar(select(Email).where(Email.idempotency_key == idempotency_key))

    async def process_email(self, event: EmailProcessedEvent) -> TriageOutcome:
        """Persist and route one event, returning a safe duplicate outcome if seen."""

        payload = event.payload
        sender_email = payload.sender_email.lower()

        async with self._session_factory() as session:
            existing = await self._email_by_idempotency_key(session, event.idempotency_key)
            if existing is not None:
                logger.info(
                    "email_event_duplicate",
                    email_id=str(existing.id),
                    idempotency_key=event.idempotency_key,
                )
                return TriageOutcome(
                    email_id=existing.id,
                    priority=Priority(existing.priority),
                    duplicate=True,
                    notified=False,
                )

            muted_sender = await session.scalar(
                select(MutedSender.id).where(MutedSender.sender_email == sender_email)
            )
            priority = Priority.P2 if muted_sender is not None else payload.priority
            email_id = uuid4()
            notification_id = uuid4()
            email_status = EmailStatus.ARCHIVED if priority is Priority.P2 else EmailStatus.NEW
            if priority is Priority.P0:
                notification_status = NotificationDeliveryStatus.FAILED
            elif priority is Priority.P1:
                notification_status = NotificationDeliveryStatus.PENDING_BATCH
            else:
                notification_status = NotificationDeliveryStatus.ARCHIVED

            email = Email(
                id=email_id,
                idempotency_key=event.idempotency_key,
                message_id=payload.message_id,
                source=payload.source.value,
                sender_email=sender_email,
                sender_name=payload.sender_name,
                subject=payload.subject,
                snippet=payload.snippet,
                category=payload.category.value,
                priority=priority.value,
                summary_zh=payload.summary_zh,
                action_required=payload.action_required,
                detected_deadline=payload.detected_deadline,
                classification_method=payload.classification_method.value,
                status=email_status.value,
                received_at=payload.received_at,
            )
            notification = Notification(
                id=notification_id,
                email_id=email_id,
                priority=priority.value,
                delivery_status=notification_status.value,
                title=payload.subject,
                body_markdown=f"{payload.summary_zh}\n\n{payload.snippet}",
            )
            audit_log = AuditLog(
                id=uuid4(),
                trace_id=event.trace_id,
                actor="core",
                action="email.ingested",
                details={
                    "email_id": str(email_id),
                    "idempotency_key": event.idempotency_key,
                    "priority": priority.value,
                    "muted_sender": muted_sender is not None,
                },
            )

            try:
                session.add(email)
                session.add(notification)
                session.add(audit_log)
                await session.commit()
            except IntegrityError:
                await session.rollback()
                existing = await self._email_by_idempotency_key(
                    session,
                    event.idempotency_key,
                )
                if existing is None:
                    raise
                return TriageOutcome(
                    email_id=existing.id,
                    priority=Priority(existing.priority),
                    duplicate=True,
                    notified=False,
                )

        notified = False
        if priority is Priority.P0:
            push_request = TelegramPushRequest(
                notification_id=notification_id,
                priority=Priority.P0,
                title=payload.subject,
                body_markdown=f"**{payload.summary_zh}**\n\n{payload.snippet}",
                buttons=[
                    [
                        InlineButton(
                            text="Acknowledge",
                            callback_data=f"act:ack:{email_id}",
                        ),
                        InlineButton(
                            text="Mute Sender",
                            callback_data=f"act:mute:{email_id}",
                        ),
                    ]
                ],
            )
            push_response = await self._telegram_client.notify(
                push_request,
                trace_id=str(event.trace_id),
            )
            if push_response is not None:
                async with self._session_factory() as delivery_session:
                    stored_notification = await delivery_session.get(
                        Notification,
                        notification_id,
                    )
                    if stored_notification is not None:
                        stored_notification.delivery_status = NotificationDeliveryStatus.SENT.value
                        stored_notification.telegram_message_id = push_response.telegram_message_id
                        stored_notification.sent_at = self._clock()
                        await delivery_session.commit()
                        notified = True

        return TriageOutcome(
            email_id=email_id,
            priority=priority,
            duplicate=False,
            notified=notified,
        )

    @staticmethod
    def _parse_callback(callback_data: str) -> tuple[str, UUID]:
        match = _CALLBACK_PATTERN.fullmatch(callback_data)
        if match is None:
            raise InvalidCallbackError("Unsupported callback data")
        action, entity_id = match.groups()
        try:
            return action, UUID(entity_id)
        except ValueError as exc:
            raise InvalidCallbackError("Callback entity ID is invalid") from exc

    async def handle_callback(
        self,
        request: TelegramCallbackRequest,
    ) -> TelegramCallbackResponse:
        """Apply a callback exactly once and return Telegram display text."""

        action, email_id = self._parse_callback(request.callback_data)
        trace_id = self._trace_uuid()

        async with self._session_factory() as session:
            email = await session.get(Email, email_id)
            if email is None:
                raise CallbackEmailNotFoundError(f"Unknown email: {email_id}")

            status_changed = email.status != EmailStatus.ACKNOWLEDGED.value
            if status_changed:
                email.status = EmailStatus.ACKNOWLEDGED.value

            audit_logs: list[AuditLog] = []
            if status_changed:
                audit_logs.append(
                    AuditLog(
                        id=uuid4(),
                        trace_id=trace_id,
                        actor="telegram_user",
                        action="email.acknowledged",
                        details={
                            "email_id": str(email_id),
                            "telegram_user_id": request.telegram_user_id,
                        },
                    )
                )

            muted_added = False
            if action == "mute":
                normalized_sender = email.sender_email.lower()
                existing_muted = await session.scalar(
                    select(MutedSender.id).where(MutedSender.sender_email == normalized_sender)
                )
                if existing_muted is None:
                    session.add(
                        MutedSender(
                            id=uuid4(),
                            sender_email=normalized_sender,
                        )
                    )
                    muted_added = True
                    audit_logs.append(
                        AuditLog(
                            id=uuid4(),
                            trace_id=trace_id,
                            actor="telegram_user",
                            action="sender.muted",
                            details={
                                "email_id": str(email_id),
                                "telegram_user_id": request.telegram_user_id,
                            },
                        )
                    )

            for audit_log in audit_logs:
                session.add(audit_log)

            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                return TelegramCallbackResponse(
                    success=True,
                    updated_text_suffix=("🔇 已静默该发件人" if action == "mute" else "✅ 已确认"),
                    toast_message="Action already completed",
                )

            suffix = "🔇 已静默该发件人" if action == "mute" else "✅ 已确认"
            toast = (
                "Sender muted"
                if action == "mute" and muted_added
                else "Email acknowledged"
                if status_changed
                else "Action already completed"
            )
            return TelegramCallbackResponse(
                success=True,
                updated_text_suffix=suffix,
                toast_message=toast,
            )

    @staticmethod
    def _sgt_bounds(now: datetime) -> tuple[str, datetime, datetime]:
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("clock must return a timezone-aware datetime")
        sgt_now = now.astimezone(SGT)
        start_sgt = datetime.combine(sgt_now.date(), time.min, tzinfo=SGT)
        end_sgt = start_sgt + timedelta(days=1)
        return (
            sgt_now.date().isoformat(),
            start_sgt.astimezone(UTC),
            end_sgt.astimezone(UTC),
        )

    async def get_status_summary(self) -> SystemStatusSummaryResponse:
        """Count today's SGT priorities and aggregate llm-gateway budget status."""

        date_sgt, start_utc, end_utc = self._sgt_bounds(self._clock())
        async with self._session_factory() as session:
            counts: dict[str, int] = {}
            for priority in Priority:
                count = await session.scalar(
                    select(func.count(Email.id)).where(
                        Email.priority == priority.value,
                        Email.received_at >= start_utc,
                        Email.received_at < end_utc,
                    )
                )
                counts[priority.value] = int(count or 0)

            pending_batch_count = await session.scalar(
                select(func.count(Notification.id)).where(
                    Notification.delivery_status == NotificationDeliveryStatus.PENDING_BATCH.value
                )
            )

        budget = await self._llm_client.get_budget_status(
            trace_id=str(self._trace_uuid()),
        )
        if budget is None:
            raise BudgetStatusUnavailableError("llm-gateway budget status is unavailable")

        return SystemStatusSummaryResponse(
            date_sgt=date_sgt,
            p0_count=counts[Priority.P0.value],
            p1_count=counts[Priority.P1.value],
            p2_count=counts[Priority.P2.value],
            pending_batch_count=int(pending_batch_count or 0),
            budget=budget,
        )

    async def flush_p1_batch(self) -> int:
        """Send all pending P1 items as one digest and mark them delivered."""

        structlog.contextvars.clear_contextvars()
        trace_id = uuid4()
        structlog.contextvars.bind_contextvars(trace_id=str(trace_id))

        async with self._session_factory() as session:
            pending = list(
                await session.scalars(
                    select(Notification)
                    .where(
                        Notification.priority == Priority.P1.value,
                        Notification.delivery_status
                        == NotificationDeliveryStatus.PENDING_BATCH.value,
                    )
                    .order_by(Notification.created_at, Notification.id)
                )
            )
            if not pending:
                return 0
            pending_ids = [item.id for item in pending]
            digest_items = [(item.title, item.body_markdown) for item in pending]

        body = _build_p1_digest(digest_items)
        digest_id = uuid4()
        push_request = TelegramPushRequest(
            notification_id=digest_id,
            priority=Priority.P1,
            title="Jarvis P1 Email Digest",
            body_markdown=body,
        )
        push_response = await self._telegram_client.notify(
            push_request,
            trace_id=str(trace_id),
        )
        if push_response is None:
            logger.warning("p1_batch_delivery_failed", item_count=len(pending_ids))
            return 0

        sent_at = self._clock()
        async with self._session_factory() as session:
            pending_rows = list(
                await session.scalars(
                    select(Notification).where(
                        Notification.id.in_(pending_ids),
                        Notification.delivery_status
                        == NotificationDeliveryStatus.PENDING_BATCH.value,
                    )
                )
            )
            if not pending_rows:
                return 0
            for item in pending_rows:
                item.delivery_status = NotificationDeliveryStatus.SENT.value
                item.telegram_message_id = push_response.telegram_message_id
                item.sent_at = sent_at
            session.add(
                Notification(
                    id=digest_id,
                    email_id=None,
                    priority=Priority.P1.value,
                    delivery_status=NotificationDeliveryStatus.SENT.value,
                    title=push_request.title,
                    body_markdown=push_request.body_markdown,
                    telegram_message_id=push_response.telegram_message_id,
                    sent_at=sent_at,
                )
            )
            await session.commit()
            logger.info("p1_batch_flushed", item_count=len(pending_rows))
            return len(pending_rows)

    async def record_dlq_alert(
        self,
        *,
        trace_id: UUID,
        stream_message_id: str,
        error_type: str,
    ) -> None:
        """Persist a safe DLQ audit record and emit a P0 system alert."""

        notification_id = uuid4()
        async with self._session_factory() as session:
            notification = Notification(
                id=notification_id,
                email_id=None,
                priority=Priority.P0.value,
                delivery_status=NotificationDeliveryStatus.FAILED.value,
                title="Core consumer DLQ alert",
                body_markdown=(
                    "An email event exhausted its retries. "
                    f"Stream message: {json.dumps(stream_message_id)}"
                ),
            )
            audit_log = AuditLog(
                id=uuid4(),
                trace_id=trace_id,
                actor="core",
                action="dlq.routed",
                details={
                    "stream_message_id": stream_message_id,
                    "error_type": error_type,
                },
            )
            session.add(notification)
            session.add(audit_log)
            await session.commit()

        title = "Core consumer DLQ alert"
        body_markdown = (
            f"An email event exhausted its retries. Stream message: {json.dumps(stream_message_id)}"
        )
        push_response = await self._telegram_client.notify(
            TelegramPushRequest(
                notification_id=notification_id,
                priority=Priority.P0,
                title=title,
                body_markdown=body_markdown,
            ),
            trace_id=str(trace_id),
        )
        if push_response is not None:
            async with self._session_factory() as session:
                stored_notification = await session.get(Notification, notification_id)
                if stored_notification is not None:
                    stored_notification.delivery_status = NotificationDeliveryStatus.SENT.value
                    stored_notification.telegram_message_id = push_response.telegram_message_id
                    stored_notification.sent_at = self._clock()
                    await session.commit()
