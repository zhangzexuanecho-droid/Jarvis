"""Environment-backed configuration for the Telegram gateway."""

from functools import lru_cache

from pydantic import AnyHttpUrl, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from the Telegram gateway environment."""

    model_config = SettingsConfigDict(case_sensitive=False, extra="ignore")

    allowed_telegram_user_id: int = Field(gt=0)
    core_api_token: SecretStr
    core_api_url: AnyHttpUrl
    telegram_bot_token: SecretStr
    tg_gw_auth_token: SecretStr


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings instance."""

    # Pydantic Settings populates required fields from environment variables.
    return Settings()  # type: ignore[call-arg]
