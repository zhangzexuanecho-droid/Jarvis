"""Request and response contracts for the LLM gateway."""

from pydantic import BaseModel, Field, field_validator

from shared_contracts._validators import validate_iso_deadline
from shared_contracts.events import (
    EmailCategory,
    EmailSource,
    Priority,
)


class ClassifyEmailRequest(BaseModel):
    """Bounded email data submitted for semantic classification."""

    sender_email: str = Field(min_length=1, max_length=320)
    sender_name: str | None = None
    source: EmailSource
    subject: str = Field(min_length=1)
    body_excerpt: str = Field(max_length=2000)


class ClassifyEmailResponse(BaseModel):
    """Schema-validated response returned by DeepSeek."""

    category: EmailCategory
    priority: Priority
    summary_zh: str = Field(min_length=1, max_length=200)
    action_required: bool
    detected_deadline: str | None = None
    model_used: str = Field(min_length=1)
    prompt_tokens: int = Field(ge=0)
    completion_tokens: int = Field(ge=0)
    estimated_cost_usd: float = Field(ge=0.0)

    @field_validator("detected_deadline")
    @classmethod
    def validate_detected_deadline(cls, value: str | None) -> str | None:
        return validate_iso_deadline(value)


class BudgetStatusResponse(BaseModel):
    """Current daily DeepSeek budget and request usage."""

    date_utc: str
    spent_usd: float = Field(ge=0.0)
    daily_budget_usd: float = Field(gt=0.0)
    remaining_usd: float = Field(ge=0.0)
    request_count: int = Field(ge=0)
