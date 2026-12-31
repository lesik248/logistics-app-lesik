from enum import StrEnum
from functools import lru_cache
import os
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from logistics_app_lesik.domain.enums import ProviderType


class Environment(StrEnum):
    LOCAL = "local"
    DEV = "dev"
    PROD = "prod"


class LogLevel(StrEnum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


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
    local_model_version: str = "local-v1"

    external_model_url: str | None = None
    external_model_version: str = "external-v1"
    external_model_timeout_sec: float = Field(default=2.0, gt=0)

    postgres_dsn: str = Field(
        default="postgresql+asyncpg://logistics:logistics@localhost:5432/logistics",
        min_length=1,
    )
    rabbitmq_url: str = Field(default="amqp://guest:guest@localhost:5672/", min_length=1)

    jobs_chunk_queue: str = "jobs.chunks"
    jobs_dead_letter_queue: str = "jobs.chunks.dlq"
    jobs_chunk_size: int = Field(default=100, gt=0)
    jobs_max_csv_rows: int = Field(default=10_000, gt=0)

    jobs_worker_prefetch: int = Field(default=10, gt=0)
    jobs_worker_retries: int = Field(default=3, ge=0)
    jobs_worker_retry_base_delay_sec: float = Field(default=1.0, gt=0)

    outbox_poll_interval_sec: float = Field(default=5.0, gt=0)
    outbox_batch_size: int = Field(default=100, gt=0)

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