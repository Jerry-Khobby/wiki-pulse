"""Consumer settings, loaded from environment variables and validated at startup."""

from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Every field maps to an UPPER_CASE env var (database_url -> DATABASE_URL)."""

    model_config = SettingsConfigDict(extra="ignore", frozen=True)

    # Always set by .env: required, no hidden defaults.
    kafka_brokers: str = Field(min_length=1)
    kafka_topic: str = Field(min_length=1)
    kafka_group_id: str = Field(min_length=1)
    database_url: str = Field(min_length=1)  # postgres://user:pass@host:5432/db

    # Batching: flush when either limit is reached (spec: 500 rows or 2 s).
    batch_size: int = Field(default=500, ge=1, le=50_000)
    batch_interval_seconds: float = Field(default=2.0, gt=0)

    # Tuning knobs. Durations are in seconds.
    raw_table: str = Field(
        default="raw.recentchange", pattern=r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$"
    )
    kafka_client_id: str = "wiki-pulse-consumer"
    db_retry_initial: float = Field(default=1.0, gt=0)
    db_retry_max: float = Field(default=30.0, gt=0)
    startup_timeout: float = Field(default=60.0, gt=0)  # wait this long for Kafka and Postgres
    shutdown_timeout: float = Field(default=15.0, gt=0)  # final flush budget on SIGTERM
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    port: int = Field(default=8083, ge=0, le=65535)  # PORT: /healthz, /metrics (0 = any free)

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper(cls, v: object) -> object:
        return v.upper() if isinstance(v, str) else v

    @model_validator(mode="after")
    def _check(self) -> "Settings":
        if self.db_retry_max < self.db_retry_initial:
            raise ValueError("DB_RETRY_MAX must be >= DB_RETRY_INITIAL")
        return self
