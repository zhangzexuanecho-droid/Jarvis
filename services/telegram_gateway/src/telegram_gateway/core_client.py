"""Authenticated HTTP client for core status and callback endpoints."""

import httpx
import structlog
from pydantic import ValidationError
from shared_contracts import (
    SystemStatusSummaryResponse,
    TelegramCallbackRequest,
    TelegramCallbackResponse,
)

from telegram_gateway.config import Settings

CORE_REQUEST_TIMEOUT = httpx.Timeout(10.0, connect=5.0)

logger = structlog.get_logger("telegram_gateway.core_client")


class CoreAPIClient:
    """Call core with its service bearer token and trace identifier."""

    def __init__(self, settings: Settings, http_client: httpx.AsyncClient) -> None:
        self._base_url = str(settings.core_api_url).rstrip("/")
        self._token = settings.core_api_token.get_secret_value()
        self._http_client = http_client

    def _headers(self, trace_id: str) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._token}",
            "X-Trace-ID": trace_id,
        }

    async def get_status_summary(
        self,
        *,
        trace_id: str,
    ) -> SystemStatusSummaryResponse | None:
        """Return core's status summary, degrading to None on failure."""

        try:
            response = await self._http_client.get(
                f"{self._base_url}/v1/status/summary",
                headers=self._headers(trace_id),
                timeout=CORE_REQUEST_TIMEOUT,
            )
            response.raise_for_status()
            return SystemStatusSummaryResponse.model_validate(response.json())
        except (httpx.HTTPError, ValidationError, ValueError) as exc:
            logger.warning(
                "core_status_request_failed",
                error_type=type(exc).__name__,
            )
            return None

    async def send_callback(
        self,
        request: TelegramCallbackRequest,
        *,
        trace_id: str,
    ) -> TelegramCallbackResponse | None:
        """Forward a validated callback and return None when core is unavailable."""

        try:
            response = await self._http_client.post(
                f"{self._base_url}/v1/interactions/callback",
                headers=self._headers(trace_id),
                json=request.model_dump(mode="json"),
                timeout=CORE_REQUEST_TIMEOUT,
            )
            response.raise_for_status()
            return TelegramCallbackResponse.model_validate(response.json())
        except (httpx.HTTPError, ValidationError, ValueError) as exc:
            logger.warning(
                "core_callback_request_failed",
                error_type=type(exc).__name__,
            )
            return None
