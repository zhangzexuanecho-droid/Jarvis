"""Environment-backed configuration for the LLM gateway."""

from functools import lru_cache

from pydantic import AnyHttpUrl, Field, RedisDsn, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from the LLM gateway environment."""

    model_config = SettingsConfigDict(case_sensitive=False, extra="ignore")

    daily_budget_usd: float = Field(default=0.50, gt=0.0, allow_inf_nan=False)
    deepseek_api_key: SecretStr
    deepseek_base_url: AnyHttpUrl = AnyHttpUrl("https://api.deepseek.com")
    deepseek_input_cost_per_1m: float = Field(default=0.27, ge=0.0, allow_inf_nan=False)
    deepseek_output_cost_per_1m: float = Field(default=1.10, ge=0.0, allow_inf_nan=False)
    llm_gw_auth_token: SecretStr
    redis_url: RedisDsn


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings instance."""

    # Pydantic Settings populates required fields from environment variables.
    return Settings()  # type: ignore[call-arg]
