"""Environment-backed configuration for the email worker."""

from functools import lru_cache
from pathlib import Path

from pydantic import AnyHttpUrl, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from the email worker environment."""

    model_config = SettingsConfigDict(case_sensitive=False, extra="ignore")

    llm_gateway_url: AnyHttpUrl
    llm_gw_auth_token: SecretStr
    mail_app_password: SecretStr
    mail_host: str
    mail_port: int = Field(default=993, gt=0, le=65535)
    mail_user: str
    poll_interval_seconds: int = Field(default=60, gt=0)
    redis_url: SecretStr
    rules_path: Path = Path(__file__).with_name("rules_default.yaml")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings instance."""

    # Pydantic Settings populates required fields from environment variables.
    return Settings()  # type: ignore[call-arg]
