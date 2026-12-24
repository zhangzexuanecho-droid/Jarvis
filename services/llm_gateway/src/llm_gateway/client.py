"""DeepSeek completion client with JSON-schema validation and bounded retries."""

import json
from collections.abc import Sequence
from typing import Protocol

import structlog
from openai import AsyncOpenAI, OpenAIError
from pydantic import ValidationError
from shared_contracts import ClassifyEmailRequest, ClassifyEmailResponse

from llm_gateway.budget import BudgetAccountingError, BudgetManager
from llm_gateway.config import Settings
from llm_gateway.prompts import build_email_classification_messages

MODEL_NAME = "deepseek-chat"
MAX_JSON_ATTEMPTS = 2

logger = structlog.get_logger("llm_gateway.client")


class LLMClassificationError(RuntimeError):
    """Raised when a valid classification cannot be obtained from DeepSeek."""


class UsageLike(Protocol):
    """Token usage attributes exposed by the official OpenAI response."""

    @property
    def prompt_tokens(self) -> int: ...

    @property
    def completion_tokens(self) -> int: ...


class MessageLike(Protocol):
    """Assistant message attributes used by the classifier."""

    @property
    def content(self) -> str | None: ...


class ChoiceLike(Protocol):
    """Completion choice attributes used by the classifier."""

    @property
    def message(self) -> MessageLike: ...


class CompletionLike(Protocol):
    """Completion response fields consumed by the classifier."""

    @property
    def model(self) -> str | None: ...

    @property
    def usage(self) -> UsageLike | None: ...

    @property
    def choices(self) -> Sequence[ChoiceLike]: ...


class CompletionsClient(Protocol):
    """Minimal completions API required by the classifier."""

    async def create(
        self,
        *,
        model: str,
        messages: list[dict[str, str]],
        response_format: dict[str, str],
        temperature: float,
        max_tokens: int,
    ) -> CompletionLike: ...


def create_openai_client(settings: Settings) -> AsyncOpenAI:
    """Create the official retrying async OpenAI client for DeepSeek."""

    return AsyncOpenAI(
        api_key=settings.deepseek_api_key.get_secret_value(),
        base_url=str(settings.deepseek_base_url),
        timeout=25.0,
        max_retries=2,
    )


def _extract_usage(completion: CompletionLike) -> tuple[int, int]:
    if completion.usage is None:
        raise ValueError("completion response did not include token usage")
    return completion.usage.prompt_tokens, completion.usage.completion_tokens


def _parse_completion(
    completion: CompletionLike,
    *,
    prompt_tokens: int,
    completion_tokens: int,
    estimated_cost_usd: float,
) -> ClassifyEmailResponse:
    if not completion.choices:
        raise ValueError("completion response did not include any choices")

    content = completion.choices[0].message.content
    if not isinstance(content, str) or not content.strip():
        raise ValueError("completion response content was empty")

    parsed = json.loads(content)
    if not isinstance(parsed, dict):
        raise ValueError("completion response JSON must be an object")

    payload = dict(parsed)
    detected_deadline = payload.get("detected_deadline")
    if isinstance(detected_deadline, str) and not detected_deadline.strip():
        payload["detected_deadline"] = None

    summary_zh = payload.get("summary_zh")
    if isinstance(summary_zh, str):
        payload["summary_zh"] = summary_zh.strip()[:200]

    payload["model_used"] = completion.model or MODEL_NAME
    payload["prompt_tokens"] = prompt_tokens
    payload["completion_tokens"] = completion_tokens
    payload["estimated_cost_usd"] = estimated_cost_usd
    return ClassifyEmailResponse.model_validate(payload)


class DeepSeekClassifier:
    """Classify one email with one schema-level retry."""

    def __init__(self, completions: CompletionsClient, budget: BudgetManager) -> None:
        self._completions = completions
        self._budget = budget

    async def classify(self, request: ClassifyEmailRequest) -> ClassifyEmailResponse:
        """Call DeepSeek, account for each response, and validate its JSON object."""

        messages = build_email_classification_messages(request)
        last_error: Exception | None = None

        for attempt_index in range(MAX_JSON_ATTEMPTS):
            await self._budget.ensure_budget_available()
            try:
                completion = await self._completions.create(
                    model=MODEL_NAME,
                    messages=messages,
                    response_format={"type": "json_object"},
                    temperature=0.0,
                    max_tokens=512,
                )
            except OpenAIError as exc:
                raise LLMClassificationError("DeepSeek request failed") from exc

            try:
                prompt_tokens, completion_tokens = _extract_usage(completion)
                estimated_cost_usd = await self._budget.record_usage(
                    prompt_tokens,
                    completion_tokens,
                )
                response = _parse_completion(
                    completion,
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    estimated_cost_usd=estimated_cost_usd,
                )
                logger.info(
                    "llm_classification_succeeded",
                    category=response.category.value,
                    priority=response.priority.value,
                    model_used=response.model_used,
                    prompt_tokens=response.prompt_tokens,
                    completion_tokens=response.completion_tokens,
                    estimated_cost_usd=response.estimated_cost_usd,
                )
                return response
            except BudgetAccountingError as exc:
                raise LLMClassificationError("DeepSeek returned invalid usage data") from exc
            except (ValueError, ValidationError) as exc:
                last_error = exc
                logger.warning(
                    "llm_invalid_classification_response",
                    attempt=attempt_index + 1,
                    max_attempts=MAX_JSON_ATTEMPTS,
                )

        raise LLMClassificationError(
            "DeepSeek returned invalid classification JSON"
        ) from last_error
