"""Environment-backed configuration for the core service."""

from functools import lru_cache

from pydantic import AnyHttpUrl, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from the core service environment."""

    model_config = SettingsConfigDict(case_sensitive=False, extra="ignore")

    core_api_token: SecretStr
    database_url: SecretStr
    llm_gateway_url: AnyHttpUrl
    llm_gw_auth_token: SecretStr
    redis_url: SecretStr
    telegram_gateway_url: AnyHttpUrl
    tg_gw_auth_token: SecretStr


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings instance."""

    # Pydantic Settings populates required fields from environment variables.
    return Settings()  # type: ignore[call-arg]
