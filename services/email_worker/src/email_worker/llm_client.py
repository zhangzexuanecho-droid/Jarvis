"""LLM gateway client with privacy-safe, never-drop fallback behavior."""

import httpx
import structlog
from pydantic import ValidationError
from shared_contracts import (
    ClassificationMethod,
    ClassifyEmailRequest,
    ClassifyEmailResponse,
    EmailCategory,
    EmailSource,
    Priority,
)

from email_worker.config import Settings
from email_worker.models import ClassificationDecision, ParsedEmail

HTTP_TIMEOUT = httpx.Timeout(30.0, connect=5.0)

logger = structlog.get_logger("email_worker.llm_client")


def _fallback_decision(
    email: ParsedEmail,
    method: ClassificationMethod,
) -> ClassificationDecision:
    priority = Priority.P1 if email.source is EmailSource.NTU else Priority.P2
    prefix = "[AI额度已达上限/暂不可用\uff0c请查看原主题] "
    return ClassificationDecision(
        category=EmailCategory.OTHER,
        priority=priority,
        summary_zh=f"{prefix}{email.subject}"[:200],
        action_required=False,
        detected_deadline=None,
        classification_method=method,
        matched_rule_name=None,
    )


class LLMGatewayClient:
    """Call llm-gateway and convert every failure into a safe pending event."""

    def __init__(self, settings: Settings, http_client: httpx.AsyncClient) -> None:
        self._url = f"{str(settings.llm_gateway_url).rstrip('/')}/v1/classify/email"
        self._token = settings.llm_gw_auth_token.get_secret_value()
        self._http_client = http_client

    async def classify(
        self,
        email: ParsedEmail,
        *,
        trace_id: str,
    ) -> ClassificationDecision:
        """Classify an ambiguous email without ever raising provider errors."""

        request = ClassifyEmailRequest(
            sender_email=email.sender_email,
            sender_name=email.sender_name,
            source=email.source,
            subject=email.subject,
            body_excerpt=email.body_excerpt,
        )
        try:
            response = await self._http_client.post(
                self._url,
                headers={
                    "Authorization": f"Bearer {self._token}",
                    "X-Trace-ID": trace_id,
                },
                json=request.model_dump(mode="json"),
                timeout=HTTP_TIMEOUT,
            )
        except httpx.HTTPError as exc:
            logger.warning(
                "llm_gateway_request_failed",
                error_type=type(exc).__name__,
            )
            return _fallback_decision(
                email,
                ClassificationMethod.FALLBACK_LLM_ERROR,
            )

        if response.status_code == 429:
            logger.warning("llm_gateway_budget_exceeded")
            return _fallback_decision(
                email,
                ClassificationMethod.FALLBACK_BUDGET_EXCEEDED,
            )

        try:
            response.raise_for_status()
            parsed_response = ClassifyEmailResponse.model_validate(response.json())
        except (httpx.HTTPError, ValidationError, ValueError) as exc:
            logger.warning(
                "llm_gateway_invalid_response",
                error_type=type(exc).__name__,
                status_code=response.status_code,
            )
            return _fallback_decision(
                email,
                ClassificationMethod.FALLBACK_LLM_ERROR,
            )

        return ClassificationDecision(
            category=parsed_response.category,
            priority=parsed_response.priority,
            summary_zh=parsed_response.summary_zh,
            action_required=parsed_response.action_required,
            detected_deadline=parsed_response.detected_deadline,
            classification_method=ClassificationMethod.LLM_DEEPSEEK,
            matched_rule_name=None,
        )
