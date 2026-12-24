"""Contract and authentication tests for shared_contracts."""

import hashlib
import hmac
import json
import logging
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import RFC_4122, UUID, uuid1, uuid4

import httpx
import pytest
import structlog
from fastapi import FastAPI, HTTPException
from pydantic import ValidationError
from shared_contracts import (
    BudgetStatusResponse,
    ClassificationMethod,
    ClassifyEmailRequest,
    ClassifyEmailResponse,
    EmailCategory,
    EmailProcessedEvent,
    EmailProcessedPayload,
    EmailSource,
    EventEnvelope,
    InlineButton,
    Priority,
    SystemStatusSummaryResponse,
    TelegramCallbackRequest,
    TelegramCallbackResponse,
    TelegramPushRequest,
    TelegramPushResponse,
    TraceIDMiddleware,
    configure_logging,
    get_trace_id,
    verify_bearer_token,
)
from shared_contracts.logging import TRACE_ID_HEADER


def make_payload() -> EmailProcessedPayload:
    return EmailProcessedPayload(
        message_id="<message-1@example.test>",
        source=EmailSource.NTU,
        sender_email="registrar@example.test",
        sender_name="University Registrar",
        subject="Course registration deadline",
        received_at=datetime(2026, 12, 25, 1, 0, tzinfo=UTC),
        snippet="Registration closes on Friday.",
        category=EmailCategory.ACADEMIC_DDL,
        priority=Priority.P0,
        summary_zh="课程注册将于周五截止。",
        action_required=True,
        detected_deadline="2026-12-27",
        classification_method=ClassificationMethod.LLM_DEEPSEEK,
        matched_rule_name=None,
    )


def make_event() -> EventEnvelope:
    message_id = "<message-1@example.test>"
    payload = make_payload().model_copy(update={"message_id": message_id})
    return EventEnvelope(
        event_id=uuid4(),
        trace_id=uuid4(),
        event_type="email.processed.v1",
        idempotency_key=hashlib.sha256(message_id.encode()).hexdigest(),
        occurred_at=datetime(2026, 12, 25, 1, 1, tzinfo=UTC),
        payload=payload,
    )


def make_budget_status() -> BudgetStatusResponse:
    return BudgetStatusResponse(
        date_utc="2026-12-25",
        spent_usd=0.12,
        daily_budget_usd=0.50,
        remaining_usd=0.38,
        request_count=3,
    )


async def request_trace(
    app: FastAPI,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get("/trace", headers=headers)


def test_email_event_round_trip_serialization() -> None:
    event = make_event()

    restored = EventEnvelope.model_validate_json(event.model_dump_json())

    assert restored == event
    assert restored.event_type == "email.processed.v1"
    assert restored.payload.source is EmailSource.NTU
    assert restored.payload.priority is Priority.P0
    assert restored.occurred_at.utcoffset() == timedelta(0)


def test_named_email_event_contract_accepts_standard_payload() -> None:
    event = make_event()

    named_event = EmailProcessedEvent.model_validate(event.model_dump())

    assert named_event.model_dump() == event.model_dump()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("idempotency_key", "not-a-sha256-digest"),
        ("idempotency_key", "A" * 64),
        ("occurred_at", datetime(2026, 12, 25, 1, 1)),
        ("event_id", uuid1()),
        ("trace_id", uuid1()),
    ],
)
def test_event_rejects_invalid_envelope_fields(field: str, value: object) -> None:
    values = make_event().model_dump()
    values[field] = value

    with pytest.raises(ValidationError):
        EventEnvelope.model_validate(values)


def test_email_payload_enforces_limits_and_deadline_format() -> None:
    values = make_payload().model_dump()
    values["snippet"] = "x" * 301
    values["summary_zh"] = "x" * 201
    values["detected_deadline"] = "next Friday"

    with pytest.raises(ValidationError) as exc_info:
        EmailProcessedPayload.model_validate(values)

    locations = {error["loc"][0] for error in exc_info.value.errors()}
    assert locations == {"snippet", "summary_zh", "detected_deadline"}


def test_llm_contracts_validate_bounds_and_costs() -> None:
    request = ClassifyEmailRequest(
        sender_email="registrar@example.test",
        sender_name=None,
        source=EmailSource.NTU,
        subject="Deadline reminder",
        body_excerpt="x" * 2000,
    )
    response = ClassifyEmailResponse(
        category=EmailCategory.ACADEMIC_DDL,
        priority=Priority.P1,
        summary_zh="注册截止提醒。",
        action_required=True,
        detected_deadline="2026-12-27T09:00:00+08:00",
        model_used="deepseek-chat",
        prompt_tokens=100,
        completion_tokens=20,
        estimated_cost_usd=0.000049,
    )

    assert len(request.body_excerpt) == 2000
    assert response.priority is Priority.P1

    with pytest.raises(ValidationError):
        ClassifyEmailRequest.model_validate({**request.model_dump(), "body_excerpt": "x" * 2001})
    with pytest.raises(ValidationError):
        ClassifyEmailResponse.model_validate({**response.model_dump(), "estimated_cost_usd": -0.01})
    with pytest.raises(ValidationError):
        ClassifyEmailResponse.model_validate(
            {**response.model_dump(), "detected_deadline": "tomorrow"}
        )


def test_budget_status_response_validates_amounts_and_counts() -> None:
    budget = make_budget_status()

    assert budget.remaining_usd == 0.38
    for field, invalid_value in (
        ("spent_usd", -0.01),
        ("daily_budget_usd", 0.0),
        ("remaining_usd", -0.01),
        ("request_count", -1),
    ):
        with pytest.raises(ValidationError):
            BudgetStatusResponse.model_validate({**budget.model_dump(), field: invalid_value})


def test_system_status_summary_response_embeds_budget_and_counts() -> None:
    budget = make_budget_status()
    summary = SystemStatusSummaryResponse(
        date_sgt="2026-12-25",
        p0_count=1,
        p1_count=4,
        p2_count=7,
        pending_batch_count=2,
        budget=budget,
    )

    assert summary.budget == budget
    assert summary.pending_batch_count == 2
    with pytest.raises(ValidationError):
        SystemStatusSummaryResponse.model_validate(
            {**summary.model_dump(), "pending_batch_count": -1}
        )


def test_notification_contracts_enforce_callback_format_and_byte_limit() -> None:
    button = InlineButton(
        text="Acknowledge",
        callback_data=f"act:ack:{uuid4()}",
    )
    push = TelegramPushRequest(
        notification_id=uuid4(),
        priority=Priority.P0,
        title="Urgent notice",
        body_markdown="Read the details.",
        buttons=[[button]],
    )
    callback = TelegramCallbackRequest(
        telegram_user_id=123456789,
        callback_data=button.callback_data,
        telegram_message_id=42,
        telegram_chat_id=123456789,
    )
    response = TelegramCallbackResponse(
        success=True,
        updated_text_suffix="Acknowledged",
        toast_message="Done",
    )
    empty_push = TelegramPushRequest(
        notification_id=uuid4(),
        priority=Priority.P2,
        title="Archived notice",
        body_markdown="No actions are available.",
    )
    boundary_button = InlineButton(text="Mute", callback_data="act:ack:" + ("é" * 28))

    assert push.buttons == [[button]]
    assert empty_push.buttons == []
    assert empty_push.buttons is not push.buttons
    assert len(boundary_button.callback_data.encode("utf-8")) == 64
    assert callback.callback_data.startswith("act:ack:")
    assert response.success is True

    with pytest.raises(ValidationError):
        InlineButton(text="Approve", callback_data=f"approve:{uuid4()}")
    with pytest.raises(ValidationError):
        InlineButton(text="Approve", callback_data="act:ack:" + ("é" * 29))


def test_telegram_push_response_validates_message_id() -> None:
    response = TelegramPushResponse(telegram_message_id=42)

    assert response.telegram_message_id == 42
    with pytest.raises(ValidationError):
        TelegramPushResponse.model_validate({"telegram_message_id": "not-an-integer"})


def test_configure_logging_emits_utc_json_with_service_and_trace_context(
    capsys: pytest.CaptureFixture[str],
) -> None:
    trace_id = str(uuid4())
    try:
        configure_logging("shared-contracts-test", logging.INFO)
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(trace_id=trace_id)
        structlog.get_logger("contracts").info("contract_logged", result_count=2)
        captured = capsys.readouterr().out.strip()
    finally:
        structlog.contextvars.clear_contextvars()
        structlog.reset_defaults()

    record = cast(dict[str, object], json.loads(captured))
    timestamp = record["timestamp"]
    assert isinstance(timestamp, str)
    parsed_timestamp = datetime.fromisoformat(timestamp)
    assert parsed_timestamp.utcoffset() == timedelta(0)
    assert record["service_name"] == "shared-contracts-test"
    assert record["trace_id"] == trace_id
    assert record["event"] == "contract_logged"
    assert record["result_count"] == 2


@pytest.mark.asyncio
async def test_trace_middleware_reuses_valid_header_and_binds_context() -> None:
    app = FastAPI()
    app.add_middleware(TraceIDMiddleware)

    @app.get("/trace")
    async def read_trace() -> dict[str, str | None]:
        return {"trace_id": get_trace_id()}

    incoming_trace_id = str(uuid4())
    response = await request_trace(app, headers={TRACE_ID_HEADER: incoming_trace_id})

    assert response.status_code == 200
    assert response.headers[TRACE_ID_HEADER] == incoming_trace_id
    assert response.json() == {"trace_id": incoming_trace_id}


@pytest.mark.parametrize("incoming_header", [None, "not-a-uuid", str(uuid1())])
@pytest.mark.asyncio
async def test_trace_middleware_generates_uuid4_when_header_is_missing_or_invalid(
    incoming_header: str | None,
) -> None:
    app = FastAPI()
    app.add_middleware(TraceIDMiddleware)

    @app.get("/trace")
    async def read_trace() -> dict[str, str | None]:
        return {"trace_id": get_trace_id()}

    headers = {} if incoming_header is None else {TRACE_ID_HEADER: incoming_header}
    response = await request_trace(app, headers=headers)

    generated_trace_id = response.headers[TRACE_ID_HEADER]
    assert response.status_code == 200
    parsed_trace_id = UUID(generated_trace_id)
    assert parsed_trace_id.version == 4
    assert parsed_trace_id.variant == RFC_4122
    assert response.json() == {"trace_id": generated_trace_id}


def test_bearer_auth_rejects_missing_and_wrong_tokens_with_401() -> None:
    dependency = verify_bearer_token("service-secret")

    with pytest.raises(HTTPException) as missing:
        dependency(None)
    with pytest.raises(HTTPException) as wrong:
        dependency("Bearer wrong-token")

    assert missing.value.status_code == 401
    assert wrong.value.status_code == 401
    assert missing.value.headers == {"WWW-Authenticate": "Bearer"}
    assert dependency("Bearer service-secret") is None


def test_bearer_auth_uses_hmac_compare_digest(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[bytes, bytes]] = []
    original_compare_digest = hmac.compare_digest

    def recording_compare_digest(left: bytes, right: bytes) -> bool:
        calls.append((left, right))
        return original_compare_digest(left, right)

    monkeypatch.setattr("shared_contracts.security.hmac.compare_digest", recording_compare_digest)
    dependency = verify_bearer_token("service-secret")

    dependency("Bearer service-secret")
    assert calls == [(b"service-secret", b"service-secret")]

    calls.clear()
    with pytest.raises(HTTPException) as exc_info:
        dependency("Bearer café")

    assert calls == [(b"caf\xc3\xa9", b"service-secret")]
    assert exc_info.value.status_code == 401


def test_bearer_auth_rejects_empty_expected_token() -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        verify_bearer_token("")
