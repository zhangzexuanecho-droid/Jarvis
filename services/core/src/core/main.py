"""FastAPI entrypoint and lifecycle for the Jarvis core service."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, cast

import httpx
import structlog
from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from shared_contracts import (
    SystemStatusSummaryResponse,
    TelegramCallbackRequest,
    TelegramCallbackResponse,
    TraceIDMiddleware,
    configure_logging,
    verify_bearer_token,
)
from sqlalchemy.ext.asyncio import AsyncEngine

from core.clients import HTTP_TIMEOUT, LLMGatewayClient, TelegramGatewayClient
from core.config import Settings, get_settings
from core.consumer import RedisStreamClient, RedisStreamConsumer
from core.database import create_database_engine, create_session_factory
from core.scheduler import Scheduler, create_scheduler
from core.service import (
    BudgetStatusUnavailableError,
    CallbackActionError,
    CoreService,
    SessionFactory,
)

logger = structlog.get_logger("core.main")


def create_http_client() -> httpx.AsyncClient:
    """Create the shared outbound HTTP client with explicit timeouts."""

    return httpx.AsyncClient(timeout=HTTP_TIMEOUT)


def _runtime_settings(app: FastAPI) -> Settings:
    existing = cast(Settings | None, getattr(app.state, "settings", None))
    if existing is not None:
        return existing
    settings = get_settings()
    app.state.settings = settings
    return settings


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    owned_engine: AsyncEngine | None = None
    owned_redis: RedisStreamClient | None = None
    owned_http: httpx.AsyncClient | None = None
    consumer_task: asyncio.Task[None] | None = None
    scheduler: Scheduler | None = None

    try:
        service = cast(CoreService | None, getattr(app.state, "service", None))
        if service is None:
            settings = _runtime_settings(app)
            engine = cast(AsyncEngine | None, getattr(app.state, "engine", None))
            if engine is None:
                engine = create_database_engine(settings.database_url.get_secret_value())
                owned_engine = engine
                app.state.engine = engine

            session_factory = cast(
                SessionFactory | None,
                getattr(app.state, "session_factory", None),
            )
            if session_factory is None:
                session_factory = create_session_factory(engine)
                app.state.session_factory = session_factory

            redis_client = cast(
                RedisStreamClient | None,
                getattr(app.state, "redis_client", None),
            )
            if redis_client is None:
                redis_client = cast(
                    RedisStreamClient,
                    Redis.from_url(
                        settings.redis_url.get_secret_value(),
                        decode_responses=True,
                    ),
                )
                owned_redis = redis_client
                await redis_client.ping()
                app.state.redis_client = redis_client

            http_client = cast(
                httpx.AsyncClient | None,
                getattr(app.state, "http_client", None),
            )
            if http_client is None:
                http_client = create_http_client()
                owned_http = http_client
                app.state.http_client = http_client

            service = CoreService(
                session_factory,
                telegram_client=TelegramGatewayClient(settings, http_client),
                llm_client=LLMGatewayClient(settings, http_client),
            )
            app.state.service = service

        if app.state.enable_background_tasks:
            redis_client = cast(
                RedisStreamClient | None,
                getattr(app.state, "redis_client", None),
            )
            if redis_client is None:
                settings = _runtime_settings(app)
                redis_client = cast(
                    RedisStreamClient,
                    Redis.from_url(
                        settings.redis_url.get_secret_value(),
                        decode_responses=True,
                    ),
                )
                owned_redis = redis_client
                await redis_client.ping()
                app.state.redis_client = redis_client

            consumer = cast(
                RedisStreamConsumer | None,
                getattr(app.state, "consumer", None),
            )
            if consumer is None:
                consumer = RedisStreamConsumer(redis_client, service)
                app.state.consumer = consumer

            scheduler = cast(
                Scheduler | None,
                getattr(app.state, "scheduler", None),
            )
            if scheduler is None:
                scheduler = create_scheduler(service)
                app.state.scheduler = scheduler

            scheduler.start()
            consumer_task = asyncio.create_task(consumer.run())

        yield
    finally:
        if consumer_task is not None:
            consumer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                try:
                    await consumer_task
                except Exception as exc:
                    logger.warning(
                        "core_consumer_task_failed",
                        error_type=type(exc).__name__,
                    )
        if scheduler is not None:
            scheduler.shutdown(wait=False)
        if owned_http is not None:
            await owned_http.aclose()
        if owned_redis is not None:
            await owned_redis.aclose()
        if owned_engine is not None:
            await owned_engine.dispose()


async def verify_core_token(
    request: Request,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    """Validate CORE_API_TOKEN using the shared constant-time dependency."""

    settings = _runtime_settings(cast(FastAPI, request.app))
    verify_bearer_token(settings.core_api_token.get_secret_value())(authorization)


def create_app(
    settings: Settings | None = None,
    *,
    service: CoreService | None = None,
    consumer: RedisStreamConsumer | None = None,
    scheduler: Scheduler | None = None,
    engine: AsyncEngine | None = None,
    session_factory: SessionFactory | None = None,
    redis_client: RedisStreamClient | None = None,
    http_client: httpx.AsyncClient | None = None,
    enable_background_tasks: bool = True,
) -> FastAPI:
    """Build an injectable core application for production or isolated tests."""

    configure_logging("core")
    app = FastAPI(
        title="Jarvis Core",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.add_middleware(TraceIDMiddleware)
    app.state.enable_background_tasks = enable_background_tasks

    if settings is not None:
        app.state.settings = settings
    if service is not None:
        app.state.service = service
    if consumer is not None:
        app.state.consumer = consumer
    if scheduler is not None:
        app.state.scheduler = scheduler
    if engine is not None:
        app.state.engine = engine
    if session_factory is not None:
        app.state.session_factory = session_factory
    if redis_client is not None:
        app.state.redis_client = redis_client
    if http_client is not None:
        app.state.http_client = http_client

    @app.exception_handler(CallbackActionError)
    async def _callback_error_handler(
        _request: Request,
        exc: CallbackActionError,
    ) -> JSONResponse:
        logger.warning(
            "telegram_callback_rejected",
            error_code=exc.error_code,
        )
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error_code": exc.error_code,
                "message": str(exc),
            },
        )

    @app.exception_handler(BudgetStatusUnavailableError)
    async def _budget_unavailable_handler(
        _request: Request,
        _exc: BudgetStatusUnavailableError,
    ) -> JSONResponse:
        logger.warning("llm_gateway_unavailable")
        return JSONResponse(
            status_code=503,
            content={
                "error_code": "LLM_GATEWAY_UNAVAILABLE",
                "message": "LLM gateway budget status is currently unavailable",
            },
        )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post(
        "/v1/interactions/callback",
        response_model=TelegramCallbackResponse,
    )
    async def interaction_callback(
        payload: TelegramCallbackRequest,
        request: Request,
        _: Annotated[None, Depends(verify_core_token)],
    ) -> TelegramCallbackResponse:
        active_service = cast(CoreService, request.app.state.service)
        return await active_service.handle_callback(payload)

    @app.get(
        "/v1/status/summary",
        response_model=SystemStatusSummaryResponse,
    )
    async def status_summary(
        request: Request,
        _: Annotated[None, Depends(verify_core_token)],
    ) -> SystemStatusSummaryResponse:
        active_service = cast(CoreService, request.app.state.service)
        return await active_service.get_status_summary()

    return app


app = create_app()
