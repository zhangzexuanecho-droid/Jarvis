"""FastAPI entrypoint for the Jarvis LLM gateway."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, cast

import structlog
from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse
from openai import AsyncOpenAI
from redis.asyncio import Redis
from redis.exceptions import RedisError
from shared_contracts import (
    BudgetStatusResponse,
    ClassifyEmailRequest,
    ClassifyEmailResponse,
    TraceIDMiddleware,
    configure_logging,
    verify_bearer_token,
)

from llm_gateway.budget import BudgetExceededError, BudgetManager, RedisClient
from llm_gateway.client import (
    CompletionsClient,
    DeepSeekClassifier,
    LLMClassificationError,
    create_openai_client,
)
from llm_gateway.config import Settings, get_settings

logger = structlog.get_logger("llm_gateway.main")


def _runtime_settings(app: FastAPI) -> Settings:
    existing = cast(Settings | None, getattr(app.state, "settings", None))
    if existing is not None:
        return existing
    settings = get_settings()
    app.state.settings = settings
    return settings


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    owned_redis: RedisClient | None = None
    owned_openai: AsyncOpenAI | None = None

    try:
        settings = _runtime_settings(app)
        budget = cast(BudgetManager | None, getattr(app.state, "budget", None))
        redis_client = cast(RedisClient | None, getattr(app.state, "redis_client", None))
        if budget is None:
            if redis_client is None:
                redis_client = cast(
                    RedisClient,
                    Redis.from_url(str(settings.redis_url), decode_responses=True),
                )
                owned_redis = redis_client
                await redis_client.ping()
                app.state.redis_client = redis_client
            budget = BudgetManager(
                redis_client,
                daily_budget_usd=settings.daily_budget_usd,
                input_cost_per_1m=settings.deepseek_input_cost_per_1m,
                output_cost_per_1m=settings.deepseek_output_cost_per_1m,
            )
            app.state.budget = budget

        classifier = cast(DeepSeekClassifier | None, getattr(app.state, "classifier", None))
        if classifier is None:
            openai_client = cast(AsyncOpenAI | None, getattr(app.state, "openai_client", None))
            if openai_client is None:
                openai_client = create_openai_client(settings)
                owned_openai = openai_client
                app.state.openai_client = openai_client
            completions = cast(CompletionsClient, openai_client.chat.completions)
            classifier = DeepSeekClassifier(completions, budget)
            app.state.classifier = classifier
        yield
    finally:
        if owned_openai is not None:
            await owned_openai.close()
        if owned_redis is not None:
            await owned_redis.aclose()


async def verify_service_token(
    request: Request,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    """Apply the shared constant-time bearer dependency using runtime settings."""

    settings = _runtime_settings(cast(FastAPI, request.app))
    verify_bearer_token(settings.llm_gw_auth_token.get_secret_value())(authorization)


def create_app(
    settings: Settings | None = None,
    *,
    budget_manager: BudgetManager | None = None,
    classifier: DeepSeekClassifier | None = None,
    redis_client: RedisClient | None = None,
    openai_client: AsyncOpenAI | None = None,
) -> FastAPI:
    """Build an isolated application instance with optional dependency injection."""

    configure_logging("llm-gateway")
    app = FastAPI(
        title="Jarvis LLM Gateway",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.add_middleware(TraceIDMiddleware)

    if settings is not None:
        app.state.settings = settings
    if budget_manager is not None:
        app.state.budget = budget_manager
    if classifier is not None:
        app.state.classifier = classifier
    if redis_client is not None:
        app.state.redis_client = redis_client
    if openai_client is not None:
        app.state.openai_client = openai_client

    @app.exception_handler(BudgetExceededError)
    async def _budget_exceeded_handler(
        _request: Request,
        exc: BudgetExceededError,
    ) -> JSONResponse:
        logger.warning(
            "llm_budget_exceeded",
            spent_usd=exc.spent_usd,
            daily_budget_usd=exc.daily_budget_usd,
        )
        return JSONResponse(
            status_code=429,
            content={
                "error_code": "BUDGET_EXCEEDED",
                "message": "Daily LLM budget has been exhausted",
                "spent_usd": exc.spent_usd,
                "daily_budget_usd": exc.daily_budget_usd,
            },
        )

    @app.exception_handler(LLMClassificationError)
    async def _classification_error_handler(
        _request: Request,
        exc: LLMClassificationError,
    ) -> JSONResponse:
        logger.warning("llm_classification_failed", error=str(exc))
        return JSONResponse(
            status_code=502,
            content={
                "error_code": "LLM_CLASSIFICATION_FAILED",
                "message": "The LLM provider did not return a valid classification",
            },
        )

    @app.exception_handler(RedisError)
    async def _redis_error_handler(
        _request: Request,
        exc: RedisError,
    ) -> JSONResponse:
        logger.warning("llm_budget_backend_unavailable", error=str(exc))
        return JSONResponse(
            status_code=503,
            content={
                "error_code": "BUDGET_BACKEND_UNAVAILABLE",
                "message": "Budget backend is currently unavailable",
            },
        )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/v1/classify/email", response_model=ClassifyEmailResponse)
    async def classify_email(
        payload: ClassifyEmailRequest,
        request: Request,
        _: Annotated[None, Depends(verify_service_token)],
    ) -> ClassifyEmailResponse:
        active_classifier = cast(DeepSeekClassifier, request.app.state.classifier)
        return await active_classifier.classify(payload)

    @app.get("/v1/budget/status", response_model=BudgetStatusResponse)
    async def budget_status(
        request: Request,
        _: Annotated[None, Depends(verify_service_token)],
    ) -> BudgetStatusResponse:
        active_budget = cast(BudgetManager, request.app.state.budget)
        return await active_budget.get_status()

    return app


app = create_app()
