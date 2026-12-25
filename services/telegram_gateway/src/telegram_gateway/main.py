"""FastAPI entrypoint and lifecycle for the Telegram gateway."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, cast

import httpx
import structlog
from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse
from shared_contracts import (
    TelegramPushRequest,
    TelegramPushResponse,
    TraceIDMiddleware,
    configure_logging,
    verify_bearer_token,
)

from telegram_gateway.bot_client import TelegramAPIError, TelegramBotClient
from telegram_gateway.config import Settings, get_settings
from telegram_gateway.core_client import CoreAPIClient
from telegram_gateway.handler import TelegramPoller, TelegramUpdateHandler

logger = structlog.get_logger("telegram_gateway.main")


def create_http_client() -> httpx.AsyncClient:
    """Create the shared outbound HTTP client for Telegram and core."""

    return httpx.AsyncClient()


def _runtime_settings(app: FastAPI) -> Settings:
    existing = cast(Settings | None, getattr(app.state, "settings", None))
    if existing is not None:
        return existing
    settings = get_settings()
    app.state.settings = settings
    return settings


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    owned_http: httpx.AsyncClient | None = None
    poll_task: asyncio.Task[None] | None = None
    try:
        settings = _runtime_settings(app)
        http_client = cast(
            httpx.AsyncClient | None,
            getattr(app.state, "http_client", None),
        )
        bot_client = cast(
            TelegramBotClient | None,
            getattr(app.state, "bot_client", None),
        )
        core_client = cast(
            CoreAPIClient | None,
            getattr(app.state, "core_client", None),
        )
        if http_client is None and (bot_client is None or core_client is None):
            http_client = create_http_client()
            owned_http = http_client
            app.state.http_client = http_client
        if bot_client is None:
            if http_client is None:
                raise RuntimeError("HTTP client is required for Telegram bot client")
            bot_client = TelegramBotClient(settings, http_client)
            app.state.bot_client = bot_client
        if core_client is None:
            if http_client is None:
                raise RuntimeError("HTTP client is required for core client")
            core_client = CoreAPIClient(settings, http_client)
            app.state.core_client = core_client

        handler = cast(
            TelegramUpdateHandler | None,
            getattr(app.state, "update_handler", None),
        )
        if handler is None:
            handler = TelegramUpdateHandler(
                settings,
                bot_client=bot_client,
                core_client=core_client,
            )
            app.state.update_handler = handler

        if app.state.enable_polling:
            poller = cast(
                TelegramPoller | None,
                getattr(app.state, "poller", None),
            )
            if poller is None:
                poller = TelegramPoller(bot_client, handler)
                app.state.poller = poller
            poll_task = asyncio.create_task(poller.run())

        yield
    finally:
        if poll_task is not None:
            poll_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                try:
                    await poll_task
                except Exception as exc:
                    logger.warning(
                        "telegram_poll_task_failed",
                        error_type=type(exc).__name__,
                    )
        if owned_http is not None:
            await owned_http.aclose()


async def verify_gateway_token(
    request: Request,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    """Validate TG_GW_AUTH_TOKEN using the shared constant-time dependency."""

    settings = _runtime_settings(cast(FastAPI, request.app))
    verify_bearer_token(settings.tg_gw_auth_token.get_secret_value())(authorization)


def create_app(
    settings: Settings | None = None,
    *,
    bot_client: TelegramBotClient | None = None,
    core_client: CoreAPIClient | None = None,
    update_handler: TelegramUpdateHandler | None = None,
    poller: TelegramPoller | None = None,
    http_client: httpx.AsyncClient | None = None,
    enable_polling: bool = True,
) -> FastAPI:
    """Build an injectable Telegram gateway application."""

    configure_logging("telegram-gateway")
    app = FastAPI(
        title="Jarvis Telegram Gateway",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.add_middleware(TraceIDMiddleware)
    app.state.enable_polling = enable_polling

    if settings is not None:
        app.state.settings = settings
    if bot_client is not None:
        app.state.bot_client = bot_client
    if core_client is not None:
        app.state.core_client = core_client
    if update_handler is not None:
        app.state.update_handler = update_handler
    if poller is not None:
        app.state.poller = poller
    if http_client is not None:
        app.state.http_client = http_client

    @app.exception_handler(TelegramAPIError)
    async def _telegram_error_handler(
        _request: Request,
        _exc: TelegramAPIError,
    ) -> JSONResponse:
        logger.warning("telegram_api_request_failed")
        return JSONResponse(
            status_code=502,
            content={
                "error_code": "TELEGRAM_API_ERROR",
                "message": "Telegram Bot API request failed",
            },
        )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/internal/notify", response_model=TelegramPushResponse)
    async def internal_notify(
        payload: TelegramPushRequest,
        request: Request,
        _: Annotated[None, Depends(verify_gateway_token)],
    ) -> TelegramPushResponse:
        active_bot = cast(TelegramBotClient, request.app.state.bot_client)
        message_id = await active_bot.send_notification(payload)
        return TelegramPushResponse(telegram_message_id=message_id)

    return app


app = create_app()
