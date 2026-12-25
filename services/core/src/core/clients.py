"""Authenticated HTTP clients for core's internal service dependencies."""

import httpx
import structlog
from pydantic import ValidationError
from shared_contracts import (
    BudgetStatusResponse,
    TelegramPushRequest,
    TelegramPushResponse,
)

from core.config import Settings

HTTP_TIMEOUT = httpx.Timeout(10.0, connect=5.0)

logger = structlog.get_logger("core.clients")


class TelegramGatewayClient:
    """Send notification cards to telegram-gateway with explicit degradation."""

    def __init__(self, settings: Settings, http_client: httpx.AsyncClient) -> None:
        self._base_url = str(settings.telegram_gateway_url).rstrip("/")
        self._token = settings.tg_gw_auth_token.get_secret_value()
        self._http_client = http_client

    async def notify(
        self,
        request: TelegramPushRequest,
        *,
        trace_id: str,
    ) -> TelegramPushResponse | None:
        """Push one Telegram notification or return None on an upstream failure."""

        headers = {
            "Authorization": f"Bearer {self._token}",
            "X-Trace-ID": trace_id,
        }
        try:
            response = await self._http_client.post(
                f"{self._base_url}/internal/notify",
                headers=headers,
                json=request.model_dump(mode="json"),
                timeout=HTTP_TIMEOUT,
            )
            response.raise_for_status()
            return TelegramPushResponse.model_validate(response.json())
        except (httpx.HTTPError, ValidationError, ValueError) as exc:
            logger.warning(
                "telegram_notification_delivery_failed",
                error_type=type(exc).__name__,
                notification_id=str(request.notification_id),
            )
            return None


class LLMGatewayClient:
    """Read llm-gateway budget status without exposing service credentials."""

    def __init__(self, settings: Settings, http_client: httpx.AsyncClient) -> None:
        self._base_url = str(settings.llm_gateway_url).rstrip("/")
        self._token = settings.llm_gw_auth_token.get_secret_value()
        self._http_client = http_client

    async def get_budget_status(
        self,
        *,
        trace_id: str,
    ) -> BudgetStatusResponse | None:
        """Return budget status or None when llm-gateway is unavailable."""

        headers = {
            "Authorization": f"Bearer {self._token}",
            "X-Trace-ID": trace_id,
        }
        try:
            response = await self._http_client.get(
                f"{self._base_url}/v1/budget/status",
                headers=headers,
                timeout=HTTP_TIMEOUT,
            )
            response.raise_for_status()
            return BudgetStatusResponse.model_validate(response.json())
        except (httpx.HTTPError, ValidationError, ValueError) as exc:
            logger.warning(
                "llm_budget_status_unavailable",
                error_type=type(exc).__name__,
            )
            return None
