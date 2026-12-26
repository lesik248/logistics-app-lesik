from enum import StrEnum
from functools import lru_cache
import os
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Environment(StrEnum):
    LOCAL = "local"
    DEV = "dev"
    PROD = "prod"


class LogLevel(StrEnum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


class ProviderType(StrEnum):
    EXTERNAL = "external"
    LOCAL = "local"


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: Environment = Environment.LOCAL
    logging_level: LogLevel = LogLevel.INFO
    logging_format: str = "json"

    redis_url: str = Field(default="redis://localhost:6379/0", min_length=1)
    cache_ttl_sec: int = Field(default=300, gt=0)
    session_ttl_sec: int = Field(default=1800, gt=0)
    session_history_limit: int = Field(default=10, gt=0)

    primary_provider: ProviderType = ProviderType.EXTERNAL
    fallback_enabled: bool = True
    local_model_version: str = "local-v1"

    external_model_url: str | None = None
    external_model_timeout_sec: float = Field(default=2.0, gt=0)
    external_model_version: str = "external-v1"

    @model_validator(mode="after")
    def validate_provider_settings(self) -> "Config":
        if self.primary_provider is ProviderType.EXTERNAL and not self.external_model_url:
            raise ValueError(
                "external_model_url is required when primary_provider is external"
            )
        return self


@lru_cache
def get_config() -> Config:
    env_file = os.getenv("ENV_FILE", ".env")
    return Config(_env_file=Path(env_file))
