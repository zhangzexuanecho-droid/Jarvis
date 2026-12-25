"""Offline tests for the Telegram gateway security and lifecycle boundaries."""

import asyncio
import json
import traceback
from collections.abc import Iterator
from typing import cast
from uuid import uuid4

import httpx
import pytest
import structlog
from fastapi.testclient import TestClient
from pydantic import AnyHttpUrl, SecretStr
from shared_contracts import (
    BudgetStatusResponse,
    Priority,
    SystemStatusSummaryResponse,
    TelegramCallbackRequest,
    TelegramCallbackResponse,
    configure_logging,
)
from telegram_gateway.bot_client import (
    TELEGRAM_MESSAGE_LIMIT,
    TelegramAPIError,
    TelegramBotClient,
)
from telegram_gateway.config import Settings
from telegram_gateway.core_client import CoreAPIClient
from telegram_gateway.handler import TelegramPoller, TelegramUpdateHandler
from telegram_gateway.main import create_app

ALLOWED_USER_ID = 123456789
UNAUTHORIZED_USER_ID = 987654321
GATEWAY_AUTH_HEADERS = {
    "Authorization": "Bearer telegram-gateway-secret",
}


@pytest.fixture(autouse=True)
def isolate_telegram_logging() -> Iterator[None]:
    configure_logging("telegram-gateway")
    structlog.contextvars.clear_contextvars()
    try:
        yield
    finally:
        structlog.contextvars.clear_contextvars()


def make_settings() -> Settings:
    return Settings(
        allowed_telegram_user_id=ALLOWED_USER_ID,
        core_api_token=SecretStr("core-api-secret"),
        core_api_url=AnyHttpUrl("http://core:8000"),
        telegram_bot_token=SecretStr("telegram-bot-secret"),
        tg_gw_auth_token=SecretStr("telegram-gateway-secret"),
    )


def request_json(request: httpx.Request) -> dict[str, object]:
    return cast(dict[str, object], json.loads(request.content))


def status_summary() -> SystemStatusSummaryResponse:
    return SystemStatusSummaryResponse(
        date_sgt="2026-12-25",
        p0_count=2,
        p1_count=5,
        p2_count=9,
        pending_batch_count=3,
        budget=BudgetStatusResponse(
            date_utc="2026-12-25",
            spent_usd=0.12,
            daily_budget_usd=0.50,
            remaining_usd=0.38,
            request_count=4,
        ),
    )


class TelegramTransport:
    """Mock official Bot API endpoint."""

    def __init__(self, *, fail_first_html: bool = False) -> None:
        self.fail_first_html = fail_first_html
        self.requests: list[httpx.Request] = []
        self.failed_html_once = False
        self.next_message_id = 701

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        method = request.url.path.rsplit("/", 1)[-1]
        if method == "sendMessage":
            payload = request_json(request)
            if self.fail_first_html and not self.failed_html_once and "parse_mode" in payload:
                self.failed_html_once = True
                return httpx.Response(
                    400,
                    json={"ok": False, "description": "can't parse entities"},
                )
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": {"message_id": self.next_message_id},
                },
            )
        if method in {"answerCallbackQuery", "editMessageText"}:
            return httpx.Response(200, json={"ok": True, "result": True})
        return httpx.Response(404, json={"ok": False})


class CoreTransport:
    """Mock core API used by Telegram handler tests."""

    def __init__(self, *, available: bool = True) -> None:
        self.available = available
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self.available:
            return httpx.Response(503, json={"detail": "unavailable"})
        if request.url.path == "/v1/status/summary":
            return httpx.Response(
                200,
                json=status_summary().model_dump(mode="json"),
            )
        if request.url.path == "/v1/interactions/callback":
            return httpx.Response(
                200,
                json=TelegramCallbackResponse(
                    success=True,
                    updated_text_suffix="✅ 已确认",
                    toast_message="Email acknowledged",
                ).model_dump(mode="json"),
            )
        return httpx.Response(404)


def make_clients(
    telegram_transport: TelegramTransport,
    core_transport: CoreTransport,
) -> tuple[
    TelegramBotClient,
    CoreAPIClient,
    httpx.AsyncClient,
    httpx.AsyncClient,
]:
    settings = make_settings()
    telegram_http = httpx.AsyncClient(
        transport=httpx.MockTransport(telegram_transport),
        timeout=httpx.Timeout(5.0),
    )
    core_http = httpx.AsyncClient(
        transport=httpx.MockTransport(core_transport),
        timeout=httpx.Timeout(5.0),
    )
    return (
        TelegramBotClient(settings, telegram_http),
        CoreAPIClient(settings, core_http),
        telegram_http,
        core_http,
    )


@pytest.mark.asyncio
async def test_internal_notify_requires_auth_and_falls_back_to_plain_text() -> None:
    telegram_transport = TelegramTransport(fail_first_html=True)
    telegram_http = httpx.AsyncClient(
        transport=httpx.MockTransport(telegram_transport),
    )
    bot_client = TelegramBotClient(make_settings(), telegram_http)
    app = create_app(
        make_settings(),
        bot_client=bot_client,
        enable_polling=False,
    )
    transport = httpx.ASGITransport(app=app)
    payload = {
        "notification_id": str(uuid4()),
        "priority": Priority.P0.value,
        "title": "<Urgent & notice>",
        "body_markdown": "Special * symbols _ must not fail delivery",
        "buttons": [
            [
                {
                    "text": "Acknowledge",
                    "callback_data": f"act:ack:{uuid4()}",
                }
            ]
        ],
    }

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            missing = await client.post("/internal/notify", json=payload)
            wrong = await client.post(
                "/internal/notify",
                headers={"Authorization": "Bearer wrong"},
                json=payload,
            )
            valid = await client.post(
                "/internal/notify",
                headers=GATEWAY_AUTH_HEADERS,
                json=payload,
            )
    finally:
        await telegram_http.aclose()

    assert missing.status_code == 401
    assert wrong.status_code == 401
    assert valid.status_code == 200
    assert valid.json() == {"telegram_message_id": 701}
    assert len(telegram_transport.requests) == 2
    first = request_json(telegram_transport.requests[0])
    second = request_json(telegram_transport.requests[1])
    assert first["parse_mode"] == "HTML"
    assert first["chat_id"] == ALLOWED_USER_ID
    first_markup = cast(dict[str, object], first["reply_markup"])
    keyboard = cast(
        list[list[dict[str, object]]],
        first_markup["inline_keyboard"],
    )
    assert keyboard[0][0]["text"] == "Acknowledge"
    assert "parse_mode" not in second
    second_text = cast(str, second["text"])
    assert second_text.startswith("<Urgent & notice>")
    assert "Special * symbols _ must not fail delivery" in second_text
    assert second["reply_markup"] == first["reply_markup"]


@pytest.mark.asyncio
async def test_whitelist_blocks_unauthorized_message_and_callback_before_forwarding(
    capsys: pytest.CaptureFixture[str],
) -> None:
    telegram_transport = TelegramTransport()
    core_transport = CoreTransport()
    bot, core, telegram_http, core_http = make_clients(
        telegram_transport,
        core_transport,
    )
    handler = TelegramUpdateHandler(
        make_settings(),
        bot_client=bot,
        core_client=core,
    )
    updates = [
        {
            "update_id": 1,
            "message": {
                "message_id": 10,
                "from": {"id": UNAUTHORIZED_USER_ID},
                "chat": {"id": UNAUTHORIZED_USER_ID},
                "text": "/status",
            },
        },
        {
            "update_id": 2,
            "callback_query": {
                "id": "callback-1",
                "from": {"id": UNAUTHORIZED_USER_ID},
                "data": f"act:ack:{uuid4()}",
                "message": {
                    "message_id": 11,
                    "chat": {"id": UNAUTHORIZED_USER_ID},
                    "text": "Private notification",
                },
            },
        },
    ]

    try:
        results = [await handler.handle_update(update) for update in updates]
        captured = capsys.readouterr().out
    finally:
        await telegram_http.aclose()
        await core_http.aclose()

    assert results == [False, False]
    assert telegram_transport.requests == []
    assert core_transport.requests == []
    assert "unauthorized_telegram_access" in captured
    assert str(UNAUTHORIZED_USER_ID) not in captured


@pytest.mark.asyncio
async def test_status_command_formats_core_summary_and_trace_headers(
    capsys: pytest.CaptureFixture[str],
) -> None:
    telegram_transport = TelegramTransport()
    core_transport = CoreTransport()
    bot, core, telegram_http, core_http = make_clients(
        telegram_transport,
        core_transport,
    )
    handler = TelegramUpdateHandler(
        make_settings(),
        bot_client=bot,
        core_client=core,
    )

    try:
        handled = await handler.handle_update(
            {
                "update_id": 3,
                "message": {
                    "message_id": 12,
                    "from": {"id": ALLOWED_USER_ID},
                    "chat": {"id": ALLOWED_USER_ID},
                    "text": "/status@JarvisBot",
                },
            }
        )
        captured = capsys.readouterr().out
    finally:
        await telegram_http.aclose()
        await core_http.aclose()

    assert handled is True
    assert len(core_transport.requests) == 1
    core_request = core_transport.requests[0]
    assert core_request.url.path == "/v1/status/summary"
    assert core_request.headers["authorization"] == "Bearer core-api-secret"
    core_trace_id = core_request.headers["x-trace-id"]
    assert core_trace_id
    log_records = [
        cast(dict[str, object], json.loads(line))
        for line in captured.splitlines()
        if line.startswith("{")
    ]
    command_logs = [
        record for record in log_records if record["event"] == "telegram_command_received"
    ]
    assert len(command_logs) == 1
    assert command_logs[0]["command"] == "/status"
    assert command_logs[0]["trace_id"] == core_trace_id
    sent = request_json(telegram_transport.requests[0])
    assert "parse_mode" not in sent
    text = cast(str, sent["text"])
    assert "P0: 2, P1: 5, P2: 9" in text
    assert "Pending batch: 3" in text
    assert "$0.12 / $0.50" in text
    assert "remaining $0.38" in text
    assert "requests 4" in text


@pytest.mark.asyncio
async def test_internal_notify_timeout_returns_502_without_leaking_bot_token(
    capsys: pytest.CaptureFixture[str],
) -> None:
    secret_token = "telegram-bot-secret"

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(
            f"timed out for https://api.telegram.org/bot{secret_token}",
            request=request,
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler))
    bot = TelegramBotClient(make_settings(), http_client)
    app = create_app(
        make_settings(),
        bot_client=bot,
        enable_polling=False,
    )
    transport = httpx.ASGITransport(app=app)
    payload = {
        "notification_id": str(uuid4()),
        "priority": Priority.P0.value,
        "title": "Urgent",
        "body_markdown": "Body",
        "buttons": [],
    }

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.post(
                "/internal/notify",
                headers=GATEWAY_AUTH_HEADERS,
                json=payload,
            )
        captured = capsys.readouterr().out
    finally:
        await http_client.aclose()

    assert response.status_code == 502
    assert response.json() == {
        "error_code": "TELEGRAM_API_ERROR",
        "message": "Telegram Bot API request failed",
    }
    assert secret_token not in response.text
    assert secret_token not in captured


@pytest.mark.asyncio
async def test_get_updates_timeout_is_sanitized_and_poller_continues(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    secret_token = "telegram-bot-secret"
    call_count = 0

    def timeout_then_cancel(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise httpx.ReadTimeout(
                f"timeout for token {secret_token}",
                request=request,
            )
        raise asyncio.CancelledError

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(timeout_then_cancel))
    bot = TelegramBotClient(make_settings(), http_client)
    try:
        with pytest.raises(TelegramAPIError) as exc_info:
            await bot.get_updates(offset=None, timeout_seconds=1)
    finally:
        await http_client.aclose()

    formatted_exception = "".join(
        traceback.format_exception(
            type(exc_info.value),
            exc_info.value,
            exc_info.value.__traceback__,
        )
    )
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__suppress_context__ is True
    assert secret_token not in str(exc_info.value)
    assert secret_token not in formatted_exception

    call_count = 0

    async def no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("telegram_gateway.handler.asyncio.sleep", no_sleep)
    poll_http = httpx.AsyncClient(transport=httpx.MockTransport(timeout_then_cancel))
    poll_bot = TelegramBotClient(make_settings(), poll_http)
    poller = TelegramPoller(
        poll_bot,
        cast(TelegramUpdateHandler, object()),
        timeout_seconds=1,
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await poller.run()
        captured = capsys.readouterr().out
    finally:
        await poll_http.aclose()

    assert call_count == 2
    assert "telegram_poll_failed" in captured
    assert secret_token not in captured


@pytest.mark.asyncio
async def test_send_message_clamps_text_to_telegram_limit() -> None:
    telegram_transport = TelegramTransport()
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(telegram_transport))
    bot = TelegramBotClient(make_settings(), http_client)
    oversized = "x" * (TELEGRAM_MESSAGE_LIMIT + 500)

    try:
        message_id = await bot.send_plain_message(ALLOWED_USER_ID, oversized)
    finally:
        await http_client.aclose()

    assert message_id == 701
    sent = request_json(telegram_transport.requests[0])
    sent_text = cast(str, sent["text"])
    assert len(sent_text) == TELEGRAM_MESSAGE_LIMIT
    assert sent_text == "x" * TELEGRAM_MESSAGE_LIMIT


@pytest.mark.asyncio
async def test_status_command_degrades_when_core_is_unavailable() -> None:
    telegram_transport = TelegramTransport()
    core_transport = CoreTransport(available=False)
    bot, core, telegram_http, core_http = make_clients(
        telegram_transport,
        core_transport,
    )
    handler = TelegramUpdateHandler(
        make_settings(),
        bot_client=bot,
        core_client=core,
    )

    try:
        await handler.handle_update(
            {
                "update_id": 4,
                "message": {
                    "message_id": 13,
                    "from": {"id": ALLOWED_USER_ID},
                    "chat": {"id": ALLOWED_USER_ID},
                    "text": "/status",
                },
            }
        )
    finally:
        await telegram_http.aclose()
        await core_http.aclose()

    assert len(core_transport.requests) == 1
    sent = request_json(telegram_transport.requests[0])
    assert "temporarily unavailable" in cast(str, sent["text"])


@pytest.mark.asyncio
async def test_callback_forwards_to_core_answers_toast_and_removes_keyboard() -> None:
    telegram_transport = TelegramTransport()
    core_transport = CoreTransport()
    bot, core, telegram_http, core_http = make_clients(
        telegram_transport,
        core_transport,
    )
    handler = TelegramUpdateHandler(
        make_settings(),
        bot_client=bot,
        core_client=core,
    )
    callback_data = f"act:ack:{uuid4()}"

    try:
        handled = await handler.handle_update(
            {
                "update_id": 5,
                "callback_query": {
                    "id": "callback-allowed",
                    "from": {"id": ALLOWED_USER_ID},
                    "data": callback_data,
                    "message": {
                        "message_id": 55,
                        "chat": {"id": ALLOWED_USER_ID},
                        "text": "Urgent notification",
                    },
                },
            }
        )
    finally:
        await telegram_http.aclose()
        await core_http.aclose()

    assert handled is True
    assert len(core_transport.requests) == 1
    core_request = core_transport.requests[0]
    assert core_request.url.path == "/v1/interactions/callback"
    assert core_request.headers["authorization"] == "Bearer core-api-secret"
    assert core_request.headers["x-trace-id"]
    forwarded = request_json(core_request)
    assert forwarded == {
        "telegram_user_id": ALLOWED_USER_ID,
        "callback_data": callback_data,
        "telegram_message_id": 55,
        "telegram_chat_id": ALLOWED_USER_ID,
    }
    assert [request.url.path.rsplit("/", 1)[-1] for request in telegram_transport.requests] == [
        "answerCallbackQuery",
        "editMessageText",
    ]
    toast = request_json(telegram_transport.requests[0])
    assert toast["text"] == "Email acknowledged"
    edit = request_json(telegram_transport.requests[1])
    assert edit["text"] == "Urgent notification\n\n✅ 已确认"
    assert edit["reply_markup"] == {"inline_keyboard": []}


class FakeHTTPClient:
    def __init__(self) -> None:
        self.close_calls: list[str] = []

    async def aclose(self) -> None:
        self.close_calls.append("closed")

    def closed(self) -> bool:
        return bool(self.close_calls)


class FakePoller:
    def __init__(self) -> None:
        self.started = False
        self.stopped = False

    async def run(self) -> None:
        self.started = True
        try:
            await asyncio.Event().wait()
        finally:
            self.stopped = True

    def has_started(self) -> bool:
        return self.started

    def has_stopped(self) -> bool:
        return self.stopped


def test_lifespan_starts_and_cancels_polling_and_closes_http_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_http = FakeHTTPClient()
    fake_poller = FakePoller()

    def fake_create_http_client() -> httpx.AsyncClient:
        return cast(httpx.AsyncClient, fake_http)

    monkeypatch.setattr("telegram_gateway.main.create_http_client", fake_create_http_client)
    app = create_app(
        make_settings(),
        poller=cast(TelegramPoller, fake_poller),
        enable_polling=True,
    )

    with TestClient(app) as client:
        response = client.get("/healthz")

        assert response.status_code == 200
        assert fake_poller.has_started()

    assert fake_poller.has_stopped()
    assert fake_http.closed()


def test_telegram_gateway_package_contract_types_are_exposed() -> None:
    request = TelegramCallbackRequest(
        telegram_user_id=ALLOWED_USER_ID,
        callback_data=f"act:ack:{uuid4()}",
        telegram_message_id=1,
        telegram_chat_id=ALLOWED_USER_ID,
    )

    assert request.telegram_user_id == ALLOWED_USER_ID
