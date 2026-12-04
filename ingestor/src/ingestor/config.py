"""Ingestor settings, loaded from environment variables and validated at startup."""

from typing import Literal

from pydantic import Field, HttpUrl, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Every field maps to an UPPER_CASE env var (user_agent -> USER_AGENT)."""

    model_config = SettingsConfigDict(
        extra="ignore",  # compose passes vars meant for other services (DATABASE_URL, ...)
        frozen=True,  # settings never change after startup
    )

    # Always set by .env: required, no hidden defaults.
    stream_url: HttpUrl  # STREAM_URL
    user_agent: str = Field(min_length=1)
    kafka_brokers: str = Field(min_length=1)  # "kafka:9092" or "a:9092,b:9092"
    kafka_topic: str = Field(min_length=1)
    kafka_dlq_topic: str = Field(min_length=1)

    # Tuning knobs: sensible defaults, overridable. Durations are in seconds.
    stream_idle_timeout: float = Field(default=60.0, gt=0)
    backoff_initial: float = Field(default=1.0, gt=0)
    backoff_max: float = Field(default=60.0, gt=0)
    kafka_client_id: str = "wiki-pulse-ingestor"
    wiki_filter: str = ""  # "enwiki,dewiki"; empty means all wikis
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    shutdown_timeout: float = Field(default=15.0, gt=0)
    port: int = Field(default=8081, ge=0, le=65535)  # PORT: /healthz, /metrics (0 = any free)

    @property
    def health_stale_after(self) -> float:
        """Silence longer than one idle timeout plus a full backoff means stuck."""
        return self.stream_idle_timeout + self.backoff_max + 30.0

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper(cls, v: object) -> object:
        return v.upper() if isinstance(v, str) else v

    @model_validator(mode="after")
    def _check(self) -> "Settings":
        if self.kafka_topic == self.kafka_dlq_topic:
            raise ValueError("KAFKA_DLQ_TOPIC must differ from KAFKA_TOPIC")
        if self.backoff_max < self.backoff_initial:
            raise ValueError("BACKOFF_MAX must be >= BACKOFF_INITIAL")
        return self

    @property
    def wikis(self) -> frozenset[str]:
        """WIKI_FILTER parsed into a set; empty set means accept every wiki."""
        return frozenset(w.strip() for w in self.wiki_filter.split(",") if w.strip())