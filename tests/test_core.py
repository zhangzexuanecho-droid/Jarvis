"""Unit and HTTP tests for the Jarvis core service."""

import asyncio
import hashlib
import json
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime
from typing import cast
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
import structlog
from core.clients import LLMGatewayClient, TelegramGatewayClient
from core.config import Settings
from core.consumer import (
    CONSUMER_GROUP,
    EMAIL_EVENT_STREAM,
    RedisStreamConsumer,
    _extract_entries,
)
from core.main import create_app
from core.models import (
    AuditLog,
    Base,
    Email,
    EmailStatus,
    MutedSender,
    Notification,
    NotificationDeliveryStatus,
)
from core.service import CoreService, SessionFactory, TriageOutcome, _build_p1_digest
from fastapi.testclient import TestClient
from pydantic import AnyHttpUrl, SecretStr
from shared_contracts import (
    BudgetStatusResponse,
    ClassificationMethod,
    EmailCategory,
    EmailProcessedEvent,
    EmailProcessedPayload,
    EmailSource,
    Priority,
    configure_logging,
)
from sqlalchemy import Table, func, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

CORE_AUTH_HEADERS = {"Authorization": "Bearer core-secret"}
FIXED_CLOCK = datetime(2026, 12, 25, 4, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def isolate_core_logging() -> Iterator[None]:
    configure_logging("core")
    structlog.contextvars.clear_contextvars()
    try:
        yield
    finally:
        structlog.contextvars.clear_contextvars()


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[SessionFactory]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(lambda sync_connection: Base.metadata.create_all(sync_connection))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()


def make_settings() -> Settings:
    return Settings(
        core_api_token=SecretStr("core-secret"),
        database_url=SecretStr("sqlite+aiosqlite:///:memory:"),
        llm_gateway_url=AnyHttpUrl("http://llm-gateway:8001"),
        llm_gw_auth_token=SecretStr("llm-secret"),
        redis_url=SecretStr("redis://localhost:6379/0"),
        telegram_gateway_url=AnyHttpUrl("http://telegram-gateway:8002"),
        tg_gw_auth_token=SecretStr("telegram-secret"),
    )


def make_event(
    *,
    priority: Priority,
    idempotency_seed: str,
    sender_email: str = "registrar@example.test",
    received_at: datetime = datetime(2026, 12, 25, 1, 0, tzinfo=UTC),
    trace_id: UUID | None = None,
) -> EmailProcessedEvent:
    message_id = f"<{idempotency_seed}@example.test>"
    payload = EmailProcessedPayload(
        message_id=message_id,
        source=EmailSource.NTU,
        sender_email=sender_email,
        sender_name="University Registrar",
        subject="PRIVATE_SUBJECT",
        received_at=received_at,
        snippet="PRIVATE_SNIPPET",
        category=EmailCategory.ACADEMIC_DDL,
        priority=priority,
        summary_zh="课程注册提醒。",
        action_required=True,
        detected_deadline="2026-12-27",
        classification_method=ClassificationMethod.RULE_ENGINE,
        matched_rule_name="academic",
    )
    return EmailProcessedEvent(
        event_id=uuid4(),
        trace_id=trace_id or uuid4(),
        event_type="email.processed.v1",
        idempotency_key=hashlib.sha256(message_id.encode()).hexdigest(),
        occurred_at=datetime(2026, 12, 25, 1, 1, tzinfo=UTC),
        payload=payload,
    )


class MockUpstream:
    """Configurable in-memory Telegram and LLM gateway transport."""

    def __init__(
        self,
        *,
        telegram_message_id: int = 701,
        telegram_available: bool = True,
        budget_response: BudgetStatusResponse | None = None,
        budget_available: bool = True,
    ) -> None:
        self.telegram_message_id = telegram_message_id
        self.telegram_available = telegram_available
        self.budget_response = budget_response or BudgetStatusResponse(
            date_utc="2026-12-25",
            spent_usd=0.12,
            daily_budget_usd=0.50,
            remaining_usd=0.38,
            request_count=3,
        )
        self.budget_available = budget_available
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path == "/internal/notify":
            if not self.telegram_available:
                return httpx.Response(503, json={"detail": "unavailable"})
            return httpx.Response(
                200,
                json={"telegram_message_id": self.telegram_message_id},
            )
        if request.url.path == "/v1/budget/status":
            if not self.budget_available:
                return httpx.Response(503, json={"detail": "unavailable"})
            return httpx.Response(
                200,
                json=self.budget_response.model_dump(mode="json"),
            )
        return httpx.Response(404, json={"detail": "not found"})

    def telegram_requests(self) -> list[httpx.Request]:
        return [request for request in self.requests if request.url.path == "/internal/notify"]

    def budget_requests(self) -> list[httpx.Request]:
        return [request for request in self.requests if request.url.path == "/v1/budget/status"]


class SessionTrackingFactory:
    """Wrap a session factory and track active database sessions."""

    def __init__(self, factory: SessionFactory) -> None:
        self._factory = factory
        self.active_sessions = 0

    @asynccontextmanager
    async def _session_scope(self) -> AsyncIterator[AsyncSession]:
        self.active_sessions += 1
        try:
            async with self._factory() as session:
                yield session
        finally:
            self.active_sessions -= 1

    def __call__(self) -> AbstractAsyncContextManager[AsyncSession]:
        return self._session_scope()


class SessionBoundaryUpstream(MockUpstream):
    """Record how many DB sessions are active at each outbound HTTP call."""

    def __init__(self, session_factory: SessionTrackingFactory) -> None:
        super().__init__()
        self._tracking_factory = session_factory
        self.active_sessions_at_http: list[int] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.active_sessions_at_http.append(self._tracking_factory.active_sessions)
        return super().__call__(request)


def make_service(
    session_factory: SessionFactory,
    upstream: MockUpstream,
    *,
    clock: Callable[[], datetime] | None = None,
) -> tuple[CoreService, httpx.AsyncClient]:
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(upstream),
        timeout=httpx.Timeout(5.0),
    )
    settings = make_settings()
    service = CoreService(
        session_factory,
        telegram_client=TelegramGatewayClient(settings, http_client),
        llm_client=LLMGatewayClient(settings, http_client),
        clock=clock,
    )
    return service, http_client


class FakeStreamRedis:
    """In-memory Redis Streams double."""

    def __init__(self) -> None:
        self.group_created = False
        self.acked: list[str] = []
        self.dlq_entries: list[dict[str, str]] = []
        self.retry_counts: dict[str, int] = {}
        self.deleted: list[str] = []
        self.ping_count = 0
        self.closed = False
        self.read_calls: list[tuple[str, int | None, int | None]] = []
        self.read_responses: list[object] = []
        self.cancel_when_reads_exhausted = False

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "0",
        mkstream: bool = False,
    ) -> bool:
        assert name == EMAIL_EVENT_STREAM
        assert groupname == CONSUMER_GROUP
        assert mkstream is True
        self.group_created = True
        return True

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> object:
        assert groupname == CONSUMER_GROUP
        assert consumername
        stream_id = streams[EMAIL_EVENT_STREAM]
        self.read_calls.append((stream_id, count, block))
        if self.read_responses:
            return self.read_responses.pop(0)
        if self.cancel_when_reads_exhausted:
            raise asyncio.CancelledError
        return {}

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        assert name == EMAIL_EVENT_STREAM
        assert groupname == CONSUMER_GROUP
        self.acked.extend(ids)
        return len(ids)

    async def xadd(
        self,
        name: str,
        fields: Mapping[str, str],
    ) -> str:
        assert name == "jarvis:dlq:email"
        self.dlq_entries.append(dict(fields))
        return f"{len(self.dlq_entries)}-0"

    async def incr(self, name: str) -> int:
        count = self.retry_counts.get(name, 0) + 1
        self.retry_counts[name] = count
        return count

    async def expire(self, name: str, time: int) -> bool:
        assert time == 24 * 60 * 60
        return True

    async def delete(self, *names: str) -> int:
        self.deleted.extend(names)
        for name in names:
            self.retry_counts.pop(name, None)
        return len(names)

    async def ping(self) -> bool:
        self.ping_count += 1
        return True

    async def aclose(self) -> None:
        self.closed = True


class FailingTriageService:
    """Service double for deterministic consumer failure paths."""

    def __init__(self) -> None:
        self.process_calls = 0
        self.dlq_alerts: list[tuple[str, str]] = []

    async def process_email(self, event: EmailProcessedEvent) -> TriageOutcome:
        self.process_calls += 1
        raise RuntimeError(f"persistent failure for {event.event_id}")

    async def record_dlq_alert(
        self,
        *,
        trace_id: UUID,
        stream_message_id: str,
        error_type: str,
    ) -> None:
        self.dlq_alerts.append((stream_message_id, error_type))


def request_json(request: httpx.Request) -> dict[str, object]:
    return cast(dict[str, object], json.loads(request.content))


def test_extract_entries_supports_resp2_sequences_and_resp3_mappings() -> None:
    event_json = make_event(
        priority=Priority.P2,
        idempotency_seed="resp-parsing",
    ).model_dump_json()
    resp2_response = [
        [
            EMAIL_EVENT_STREAM,
            [
                (
                    b"1-0",
                    {
                        b"event": event_json.encode(),
                    },
                )
            ],
        ]
    ]
    resp3_response = {
        EMAIL_EVENT_STREAM: [
            (
                "2-0",
                {
                    "event": event_json,
                },
            )
        ]
    }

    assert _extract_entries(resp2_response) == [
        ("1-0", {"event": event_json}),
    ]
    assert _extract_entries(resp3_response) == [
        ("2-0", {"event": event_json}),
    ]
    assert _extract_entries(None) == []


@pytest.mark.asyncio
async def test_consumer_run_drains_pending_before_reading_new_messages(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream()
    service, http_client = make_service(session_factory, upstream)
    redis = FakeStreamRedis()
    event = make_event(priority=Priority.P2, idempotency_seed="pending-recovery")
    redis.read_responses = [
        [
            [
                EMAIL_EVENT_STREAM,
                [("pending-1", {"event": event.model_dump_json()})],
            ]
        ],
        None,
    ]
    redis.cancel_when_reads_exhausted = True
    consumer = RedisStreamConsumer(redis, service)

    try:
        with pytest.raises(asyncio.CancelledError):
            await consumer.run(block_ms=25, count=7)
    finally:
        await http_client.aclose()

    assert redis.read_calls[:3] == [
        ("0", 7, None),
        ("0", 7, None),
        (">", 7, 25),
    ]
    assert redis.acked == ["pending-1"]
    async with session_factory() as session:
        email_count = await session.scalar(select(func.count(Email.id)))
    assert email_count == 1


@pytest.mark.asyncio
async def test_consumer_retry_exhaustion_routes_to_dlq(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr("core.consumer.asyncio.sleep", fake_sleep)
    redis = FakeStreamRedis()
    failing_service = FailingTriageService()
    consumer = RedisStreamConsumer(
        redis,
        cast(CoreService, failing_service),
    )
    event = make_event(priority=Priority.P0, idempotency_seed="retry-exhaustion")

    await consumer.handle_message(
        "retry-1",
        {"event": event.model_dump_json()},
    )

    assert failing_service.process_calls == 3
    assert sleeps == [1, 2]
    assert len(redis.dlq_entries) == 1
    assert "RuntimeError" in redis.dlq_entries[0]["error"]
    assert redis.acked == ["retry-1"]
    assert failing_service.dlq_alerts == [("retry-1", "RuntimeError")]
    assert "jarvis:retry:retry-1" not in redis.retry_counts


@pytest.mark.asyncio
async def test_malformed_event_json_routes_directly_to_dlq() -> None:
    redis = FakeStreamRedis()
    failing_service = FailingTriageService()
    consumer = RedisStreamConsumer(
        redis,
        cast(CoreService, failing_service),
    )

    await consumer.handle_message("bad-1", {"event": "{not-json"})

    assert failing_service.process_calls == 0
    assert len(redis.dlq_entries) == 1
    assert redis.dlq_entries[0]["event"] == "{not-json"
    assert redis.acked == ["bad-1"]
    assert failing_service.dlq_alerts == [("bad-1", "ValidationError")]
    assert redis.retry_counts == {}


def test_p1_digest_omits_whole_lines_and_appends_summary() -> None:
    first_body = "x" * 2000
    second_body = "y" * 2000
    third_body = "z" * 2000

    digest = _build_p1_digest(
        [
            ("First", first_body),
            ("Second", second_body),
            ("Third", third_body),
        ]
    )

    assert len(digest) <= 3500
    assert f"- **First**: {first_body}" in digest
    assert "yyyy" not in digest
    assert "zzzz" not in digest
    assert digest.endswith("... 2 additional P1 email(s) omitted from this digest.")


@pytest.mark.asyncio
async def test_p0_consumer_persists_notifies_and_duplicate_is_idempotent(
    session_factory: SessionFactory,
    capsys: pytest.CaptureFixture[str],
) -> None:
    upstream = MockUpstream(telegram_message_id=901)
    service, http_client = make_service(session_factory, upstream)
    redis = FakeStreamRedis()
    consumer = RedisStreamConsumer(redis, service)
    trace_id = uuid4()
    event = make_event(
        priority=Priority.P0,
        idempotency_seed="duplicate-p0",
        trace_id=trace_id,
    )
    fields = {"event": event.model_dump_json()}
    configure_logging("core")
    structlog.contextvars.clear_contextvars()

    try:
        await consumer.handle_message("1-0", fields)
        await consumer.handle_message("2-0", fields)
        captured_output = capsys.readouterr().out
    finally:
        structlog.contextvars.clear_contextvars()
        await http_client.aclose()

    async with session_factory() as session:
        emails = list(await session.scalars(select(Email)))
        notifications = list(await session.scalars(select(Notification)))
        audit_count = await session.scalar(select(func.count(AuditLog.id)))

    assert len(emails) == 1
    assert emails[0].priority == Priority.P0.value
    assert emails[0].status == EmailStatus.NEW.value
    assert len(notifications) == 1
    assert notifications[0].delivery_status == NotificationDeliveryStatus.SENT.value
    assert notifications[0].telegram_message_id == 901
    assert audit_count == 1
    assert redis.acked == ["1-0", "2-0"]
    telegram_requests = upstream.telegram_requests()
    assert len(telegram_requests) == 1
    assert telegram_requests[0].headers["authorization"] == "Bearer telegram-secret"
    assert telegram_requests[0].headers["x-trace-id"] == str(trace_id)
    body = request_json(telegram_requests[0])
    buttons = body["buttons"]
    assert isinstance(buttons, list)
    assert buttons[0][0]["callback_data"] == f"act:ack:{emails[0].id}"
    assert buttons[0][1]["callback_data"] == f"act:mute:{emails[0].id}"

    log_records = [
        cast(dict[str, object], json.loads(line))
        for line in captured_output.splitlines()
        if line.startswith("{")
    ]
    assert log_records
    processed_logs = [
        record for record in log_records if record["event"] == "email_event_processed"
    ]
    assert len(processed_logs) == 2
    assert all(record["service_name"] == "core" for record in processed_logs)
    assert all(record["trace_id"] == str(trace_id) for record in processed_logs)
    assert "PRIVATE_SUBJECT" not in captured_output
    assert "PRIVATE_SNIPPET" not in captured_output


@pytest.mark.asyncio
async def test_p1_and_p2_events_are_persisted_and_routed_without_push(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream()
    service, http_client = make_service(session_factory, upstream)
    redis = FakeStreamRedis()
    consumer = RedisStreamConsumer(redis, service)
    p1_event = make_event(priority=Priority.P1, idempotency_seed="p1")
    p2_event = make_event(priority=Priority.P2, idempotency_seed="p2")
    try:
        await consumer.ensure_group()
        await consumer.handle_message(
            "1-0",
            {"event": p1_event.model_dump_json()},
        )
        await consumer.handle_message(
            "2-0",
            {"event": p2_event.model_dump_json()},
        )
    finally:
        await http_client.aclose()

    async with session_factory() as session:
        emails = {email.priority: email for email in await session.scalars(select(Email))}
        notifications = {
            notification.email_id: notification
            for notification in await session.scalars(select(Notification))
        }

    p1_email = emails[Priority.P1.value]
    p2_email = emails[Priority.P2.value]
    assert redis.group_created is True
    assert redis.acked == ["1-0", "2-0"]
    assert p1_email.status == EmailStatus.NEW.value
    assert (
        notifications[p1_email.id].delivery_status == NotificationDeliveryStatus.PENDING_BATCH.value
    )
    assert p2_email.status == EmailStatus.ARCHIVED.value
    assert notifications[p2_email.id].delivery_status == NotificationDeliveryStatus.ARCHIVED.value
    assert upstream.telegram_requests() == []


@pytest.mark.asyncio
async def test_muted_sender_forces_p2_archival_and_suppresses_push(
    session_factory: SessionFactory,
) -> None:
    async with session_factory() as session:
        session.add(
            MutedSender(
                id=uuid4(),
                sender_email="registrar@example.test",
            )
        )
        await session.commit()

    upstream = MockUpstream()
    service, http_client = make_service(session_factory, upstream)
    try:
        outcome = await service.process_email(
            make_event(
                priority=Priority.P0,
                idempotency_seed="muted",
                sender_email="REGISTRAR@EXAMPLE.TEST",
            )
        )
    finally:
        await http_client.aclose()

    async with session_factory() as session:
        email = await session.get(Email, outcome.email_id)
        notification = await session.scalar(
            select(Notification).where(Notification.email_id == outcome.email_id)
        )

    assert outcome.priority is Priority.P2
    assert outcome.notified is False
    assert email is not None
    assert email.priority == Priority.P2.value
    assert email.status == EmailStatus.ARCHIVED.value
    assert notification is not None
    assert notification.delivery_status == NotificationDeliveryStatus.ARCHIVED.value
    assert upstream.telegram_requests() == []


@pytest.mark.asyncio
async def test_telegram_failure_persists_failed_p0_notification(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream(telegram_available=False)
    service, http_client = make_service(session_factory, upstream)
    try:
        outcome = await service.process_email(
            make_event(priority=Priority.P0, idempotency_seed="telegram-failure")
        )
    finally:
        await http_client.aclose()

    async with session_factory() as session:
        email = await session.get(Email, outcome.email_id)
        notification = await session.scalar(
            select(Notification).where(Notification.email_id == outcome.email_id)
        )

    assert outcome.duplicate is False
    assert outcome.notified is False
    assert email is not None
    assert email.status == EmailStatus.NEW.value
    assert notification is not None
    assert notification.delivery_status == NotificationDeliveryStatus.FAILED.value
    assert len(upstream.telegram_requests()) == 1


@pytest.mark.asyncio
async def test_outbound_http_calls_run_without_open_database_sessions(
    session_factory: SessionFactory,
) -> None:
    tracking_factory = SessionTrackingFactory(session_factory)
    upstream = SessionBoundaryUpstream(tracking_factory)
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(upstream),
        timeout=httpx.Timeout(5.0),
    )
    settings = make_settings()
    service = CoreService(
        cast(SessionFactory, tracking_factory),
        telegram_client=TelegramGatewayClient(settings, http_client),
        llm_client=LLMGatewayClient(settings, http_client),
        clock=lambda: FIXED_CLOCK,
    )

    try:
        await service.process_email(
            make_event(priority=Priority.P0, idempotency_seed="boundary-p0")
        )
        await service.process_email(
            make_event(priority=Priority.P1, idempotency_seed="boundary-p1")
        )
        await service.flush_p1_batch()
        await service.record_dlq_alert(
            trace_id=uuid4(),
            stream_message_id="boundary-dlq",
            error_type="RuntimeError",
        )
    finally:
        await http_client.aclose()

    assert len(upstream.active_sessions_at_http) == 3
    assert upstream.active_sessions_at_http == [0, 0, 0]


@pytest.mark.asyncio
async def test_ack_and_mute_callbacks_are_idempotent(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream()
    service, http_client = make_service(session_factory, upstream)
    ack_email = await service.process_email(
        make_event(priority=Priority.P1, idempotency_seed="callback-ack")
    )
    mute_email = await service.process_email(
        make_event(priority=Priority.P1, idempotency_seed="callback-mute")
    )
    app = create_app(
        make_settings(),
        service=service,
        enable_background_tasks=False,
    )
    transport = httpx.ASGITransport(app=app)
    ack_payload = {
        "telegram_user_id": 123456789,
        "callback_data": f"act:ack:{ack_email.email_id}",
        "telegram_message_id": 10,
        "telegram_chat_id": 123456789,
    }
    mute_payload = {
        "telegram_user_id": 123456789,
        "callback_data": f"act:mute:{mute_email.email_id}",
        "telegram_message_id": 11,
        "telegram_chat_id": 123456789,
    }

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            first_ack = await client.post(
                "/v1/interactions/callback",
                headers=CORE_AUTH_HEADERS,
                json=ack_payload,
            )
            second_ack = await client.post(
                "/v1/interactions/callback",
                headers=CORE_AUTH_HEADERS,
                json=ack_payload,
            )
            first_mute = await client.post(
                "/v1/interactions/callback",
                headers=CORE_AUTH_HEADERS,
                json=mute_payload,
            )
            second_mute = await client.post(
                "/v1/interactions/callback",
                headers=CORE_AUTH_HEADERS,
                json=mute_payload,
            )
    finally:
        await http_client.aclose()

    assert first_ack.status_code == 200
    assert first_ack.json()["updated_text_suffix"] == "✅ 已确认"
    assert second_ack.status_code == 200
    assert second_ack.json()["toast_message"] == "Action already completed"
    assert first_mute.json()["updated_text_suffix"] == "🔇 已静默该发件人"
    assert second_mute.json()["toast_message"] == "Action already completed"

    async with session_factory() as session:
        ack_record = await session.get(Email, ack_email.email_id)
        mute_record = await session.get(Email, mute_email.email_id)
        muted_senders = list(await session.scalars(select(MutedSender)))
        muted_audits = list(
            await session.scalars(select(AuditLog).where(AuditLog.action == "sender.muted"))
        )

    assert ack_record is not None
    assert ack_record.status == EmailStatus.ACKNOWLEDGED.value
    assert mute_record is not None
    assert mute_record.status == EmailStatus.ACKNOWLEDGED.value
    assert len(muted_senders) == 1
    assert muted_senders[0].sender_email == "registrar@example.test"
    assert len(muted_audits) == 1


@pytest.mark.asyncio
async def test_callback_rejects_invalid_action_and_unknown_email(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream()
    service, http_client = make_service(session_factory, upstream)
    app = create_app(
        make_settings(),
        service=service,
        enable_background_tasks=False,
    )
    transport = httpx.ASGITransport(app=app)
    base_payload = {
        "telegram_user_id": 123456789,
        "telegram_message_id": 10,
        "telegram_chat_id": 123456789,
    }

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            invalid_action = await client.post(
                "/v1/interactions/callback",
                headers=CORE_AUTH_HEADERS,
                json={
                    **base_payload,
                    "callback_data": f"act:reject:{uuid4()}",
                },
            )
            unknown_email = await client.post(
                "/v1/interactions/callback",
                headers=CORE_AUTH_HEADERS,
                json={
                    **base_payload,
                    "callback_data": f"act:ack:{uuid4()}",
                },
            )
    finally:
        await http_client.aclose()

    assert invalid_action.status_code == 400
    assert invalid_action.json()["error_code"] == "INVALID_CALLBACK"
    assert unknown_email.status_code == 404
    assert unknown_email.json()["error_code"] == "EMAIL_NOT_FOUND"


@pytest.mark.asyncio
async def test_status_summary_aggregates_sgt_counts_budget_and_trace(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream()
    service, http_client = make_service(
        session_factory,
        upstream,
        clock=lambda: FIXED_CLOCK,
    )
    await service.process_email(make_event(priority=Priority.P0, idempotency_seed="status-p0"))
    await service.process_email(make_event(priority=Priority.P1, idempotency_seed="status-p1"))
    await service.process_email(make_event(priority=Priority.P2, idempotency_seed="status-p2"))
    app = create_app(
        make_settings(),
        service=service,
        enable_background_tasks=False,
    )
    transport = httpx.ASGITransport(app=app)
    request_trace_id = str(uuid4())

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.get(
                "/v1/status/summary",
                headers={
                    **CORE_AUTH_HEADERS,
                    "X-Trace-ID": request_trace_id,
                },
            )
    finally:
        await http_client.aclose()

    assert response.status_code == 200
    assert response.json() == {
        "date_sgt": "2026-12-25",
        "p0_count": 1,
        "p1_count": 1,
        "p2_count": 1,
        "pending_batch_count": 1,
        "budget": {
            "date_utc": "2026-12-25",
            "spent_usd": 0.12,
            "daily_budget_usd": 0.5,
            "remaining_usd": 0.38,
            "request_count": 3,
        },
    }
    budget_requests = upstream.budget_requests()
    assert len(budget_requests) == 1
    assert budget_requests[0].headers["authorization"] == "Bearer llm-secret"
    assert budget_requests[0].headers["x-trace-id"] == request_trace_id


@pytest.mark.asyncio
async def test_status_summary_degrades_to_503_when_llm_gateway_is_unavailable(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream(budget_available=False)
    service, http_client = make_service(
        session_factory,
        upstream,
        clock=lambda: FIXED_CLOCK,
    )
    app = create_app(
        make_settings(),
        service=service,
        enable_background_tasks=False,
    )
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.get(
                "/v1/status/summary",
                headers=CORE_AUTH_HEADERS,
            )
    finally:
        await http_client.aclose()

    assert response.status_code == 503
    assert response.json() == {
        "error_code": "LLM_GATEWAY_UNAVAILABLE",
        "message": "LLM gateway budget status is currently unavailable",
    }


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/v1/interactions/callback"),
        ("GET", "/v1/status/summary"),
    ],
)
@pytest.mark.parametrize("authorization", [None, "Bearer wrong-token"])
@pytest.mark.asyncio
async def test_protected_routes_reject_missing_or_wrong_bearer_tokens(
    session_factory: SessionFactory,
    method: str,
    path: str,
    authorization: str | None,
) -> None:
    upstream = MockUpstream()
    service, http_client = make_service(
        session_factory,
        upstream,
        clock=lambda: FIXED_CLOCK,
    )
    app = create_app(
        make_settings(),
        service=service,
        enable_background_tasks=False,
    )
    transport = httpx.ASGITransport(app=app)
    headers = {} if authorization is None else {"Authorization": authorization}
    callback_payload = {
        "telegram_user_id": 123456789,
        "callback_data": f"act:ack:{uuid4()}",
        "telegram_message_id": 1,
        "telegram_chat_id": 123456789,
    }

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            if method == "POST":
                response = await client.post(
                    path,
                    headers=headers,
                    json=callback_payload,
                )
            else:
                response = await client.get(path, headers=headers)
    finally:
        await http_client.aclose()

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert upstream.budget_requests() == []


@pytest.mark.asyncio
async def test_p1_batch_flush_sends_one_digest_and_is_idempotent(
    session_factory: SessionFactory,
) -> None:
    upstream = MockUpstream(telegram_message_id=555)
    service, http_client = make_service(
        session_factory,
        upstream,
        clock=lambda: FIXED_CLOCK,
    )
    try:
        await service.process_email(make_event(priority=Priority.P1, idempotency_seed="digest-1"))
        await service.process_email(make_event(priority=Priority.P1, idempotency_seed="digest-2"))
        first_count = await service.flush_p1_batch()
        second_count = await service.flush_p1_batch()
    finally:
        await http_client.aclose()

    assert first_count == 2
    assert second_count == 0
    telegram_requests = upstream.telegram_requests()
    assert len(telegram_requests) == 1
    payload = request_json(telegram_requests[0])
    assert payload["priority"] == Priority.P1.value
    assert payload["title"] == "Jarvis P1 Email Digest"
    assert payload["buttons"] == []
    async with session_factory() as session:
        pending_count = await session.scalar(
            select(func.count(Notification.id)).where(
                Notification.delivery_status == NotificationDeliveryStatus.PENDING_BATCH.value
            )
        )
    assert pending_count == 0


class FakeEngine:
    def __init__(self) -> None:
        self.disposed = False

    async def dispose(self) -> None:
        self.disposed = True


class FakeHTTPClient:
    def __init__(self) -> None:
        self.closed = False

    async def aclose(self) -> None:
        self.closed = True


def test_lifespan_initializes_and_closes_core_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_engine = FakeEngine()
    fake_redis = FakeStreamRedis()
    fake_http = FakeHTTPClient()

    def fake_create_engine(_url: str) -> AsyncEngine:
        return cast(AsyncEngine, fake_engine)

    def fake_create_session_factory(
        _engine: AsyncEngine,
    ) -> SessionFactory:
        return cast(SessionFactory, lambda: None)

    def fake_create_http_client() -> httpx.AsyncClient:
        return cast(httpx.AsyncClient, fake_http)

    def fake_redis_from_url(
        _url: str,
        *,
        decode_responses: bool = False,
    ) -> FakeStreamRedis:
        assert decode_responses is True
        return fake_redis

    monkeypatch.setattr("core.main.create_database_engine", fake_create_engine)
    monkeypatch.setattr(
        "core.main.create_session_factory",
        fake_create_session_factory,
    )
    monkeypatch.setattr("core.main.create_http_client", fake_create_http_client)
    monkeypatch.setattr("core.main.Redis.from_url", fake_redis_from_url)
    app = create_app(make_settings(), enable_background_tasks=False)

    with TestClient(app) as client:
        response = client.get("/healthz")

        assert response.status_code == 200
        assert isinstance(app.state.service, CoreService)
        assert app.state.engine is fake_engine
        assert app.state.redis_client is fake_redis
        assert app.state.http_client is fake_http
        assert fake_redis.ping_count == 1

    assert fake_engine.disposed is True
    assert fake_redis.closed is True
    assert fake_http.closed is True


def test_email_idempotency_column_is_globally_unique_and_indexed() -> None:
    table = cast(Table, Email.__table__)
    constraints = {constraint.name for constraint in table.constraints}
    indexes = {index.name for index in table.indexes}

    assert "uq_emails_idempotency_key" in constraints
    assert "ix_emails_idempotency_key" in indexes
    assert table.c.idempotency_key.nullable is False
